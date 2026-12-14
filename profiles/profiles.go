package profiles

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/coroot/coroot-cluster-agent/common"
	"github.com/coroot/coroot-cluster-agent/flags"
	"github.com/coroot/coroot-cluster-agent/k8s"
	"github.com/google/pprof/profile"
	"golang.org/x/exp/maps"
	"k8s.io/klog"
)

const (
	goCPUProfileSeconds = 10
)

type Profiles struct {
	endpoint       *url.URL
	apiKey         string
	scrapeInterval time.Duration
	scrapeTimeout  time.Duration

	httpClient *http.Client

	targets     map[string]*Target
	targetsLock sync.Mutex

	prevCache     map[ProfileKey]map[uint64]int64
	prevCacheLock sync.Mutex

	k8sPodEvents <-chan k8s.PodEvent
}

func NewProfiles() *Profiles {
	if *flags.ProfilesScrapeInterval == 0 {
		klog.Infoln("scrape interval is not set, disabling the scraper")
		return nil
	}

	ps := &Profiles{
		endpoint:       (*flags.CorootURL).JoinPath("/v1/profiles"),
		apiKey:         *flags.APIKey,
		scrapeInterval: *flags.ProfilesScrapeInterval,
		scrapeTimeout:  *flags.ProfilesScrapeTimeout,
		httpClient: &http.Client{
			Transport: &http.Transport{
				TLSClientConfig: common.TlsConfig(*flags.InsecureSkipVerify, *flags.CAFile),
			},
		},
		prevCache: map[ProfileKey]map[uint64]int64{},
		targets:   map[string]*Target{},
	}

	klog.Infof("endpoint: %s, scrape interval: %s", ps.endpoint, ps.scrapeInterval)

	return ps
}

func (ps *Profiles) ListenPodEvents(events <-chan k8s.PodEvent) {
	ps.k8sPodEvents = events
}

func (ps *Profiles) Start() {
	go ps.discoverFromPods()
	go ps.scrapeLoop()
}

func (ps *Profiles) scrapeLoop() {
	for {
		start := time.Now()
		ps.targetsLock.Lock()
		targets := maps.Values(ps.targets)
		ps.targetsLock.Unlock()

		var wg sync.WaitGroup
		for _, t := range targets {
			addr, err := url.Parse("http://" + t.Address)
			if err != nil {
				t.logger.Error(err)
				continue
			}
			for _, profileType := range goProfileTypes {
				wg.Add(1)
				go func(sn string, ls Labels, u *url.URL, pt string) {
					defer wg.Done()
					p, err := ps.scrape(pt, u)
					if err != nil {
						t.logger.Errorf("failed to scrape: %s", err)
						return
					}
					if len(p.Sample) == 0 {
						return
					}
					if p.DurationNanos == 0 {
						p.DurationNanos = ps.scrapeInterval.Nanoseconds()
					}

					ps.diff(sn, ls, SourceGo, pt, p)

					err = ps.upload(sn, ls, p)
					if err != nil {
						t.logger.Errorf("failed to upload: %s", err)
						return
					}
				}(t.ServiceName, t.Labels, addr, profileType)
			}
		}
		wg.Wait()

		duration := time.Since(start)
		klog.Infof("scraped %d targets in %s", len(targets), duration.Truncate(time.Millisecond))
		time.Sleep(ps.scrapeInterval - duration)
	}
}

func (ps *Profiles) scrape(profileType string, addr *url.URL) (*profile.Profile, error) {
	u := addr.JoinPath("/debug/pprof", profileType)
	timeout := ps.scrapeTimeout
	if profileType == GoProfileProfile {
		timeout += time.Duration(goCPUProfileSeconds) * time.Second
		q := u.Query()
		q.Set("seconds", strconv.Itoa(goCPUProfileSeconds))
		u.RawQuery = q.Encode()
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := ps.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%d: %s", resp.StatusCode, resp.Status)
	}
	p, err := profile.Parse(resp.Body)
	if err != nil {
		return nil, err
	}
	return p, nil
}

func (ps *Profiles) diff(serviceName string, labels Labels, source Source, profileType string, p *profile.Profile) {
	hashes := mergeSamples(p)
	labelsHash := labels.Hash()
	for i, st := range p.SampleType {
		cumulative := false
		switch profileType {
		case GoProfileProfile:
			switch st.Type {
			case "samples":
				st.Type = ""
				continue
			}
		case GoProfileHeap:
			switch st.Type {
			case "alloc_objects", "alloc_space":
				cumulative = true
			}
		case GoProfileMutex, GoProfileBlock:
			cumulative = true
		}

		st.Type = fmt.Sprintf("%s:%s_%s:%s", source, profileType, st.Type, st.Unit)

		if !cumulative {
			continue
		}

		key := ProfileKey{
			ServiceName: serviceName,
			LabelsHash:  labelsHash,
			ProfileType: st.Type,
		}
		// The cache is replaced rather than updated, so stacks that are gone from the profile do not pile up.
		current := make(map[uint64]int64, len(p.Sample))
		ps.prevCacheLock.Lock()
		prev, hasPrev := ps.prevCache[key]
		for j, s := range p.Sample {
			value := s.Value[i]
			current[hashes[j]] = value
			if !hasPrev {
				continue
			}
			// A value below the previous one means the counter was reset: report the current value as is.
			if d := value - prev[hashes[j]]; d >= 0 {
				s.Value[i] = d
			}
		}
		ps.prevCache[key] = current
		ps.prevCacheLock.Unlock()
	}
}

// mergeSamples merges the samples of p that have the same stack, summing all their values,
// and returns the stack hash of every remaining sample in p.Sample order.
// Sample labels are not part of the key: Go heap profiles keep a separate sample
// for every allocation size (the "bytes" label) of the same stack.
func mergeSamples(p *profile.Profile) []uint64 {
	locationHashes := make(map[*profile.Location]uint64, len(p.Location))
	indexes := make(map[uint64]int, len(p.Sample))
	hashes := make([]uint64, 0, len(p.Sample))
	merged := p.Sample[:0]
	var buf [8]byte
	h := fnv.New64a()
	for _, s := range p.Sample {
		h.Reset()
		for _, location := range s.Location {
			lh, ok := locationHashes[location]
			if !ok {
				lh = locationHash(location)
				locationHashes[location] = lh
			}
			if lh == 0 {
				continue
			}
			binary.LittleEndian.PutUint64(buf[:], lh)
			_, _ = h.Write(buf[:])
		}
		hash := h.Sum64()
		if idx, ok := indexes[hash]; ok {
			first := merged[idx]
			for i, v := range s.Value {
				first.Value[i] += v
			}
			continue
		}
		indexes[hash] = len(merged)
		hashes = append(hashes, hash)
		merged = append(merged, s)
	}
	clear(p.Sample[len(merged):])
	p.Sample = merged
	return hashes
}

// locationHash returns 0 for a location without symbolized lines, so such locations do not affect the stack hash.
func locationHash(location *profile.Location) uint64 {
	h := fnv.New64a()
	var buf [8]byte
	symbolized := false
	for _, line := range location.Line {
		if line.Function == nil {
			continue
		}
		symbolized = true
		_, _ = h.Write([]byte(line.Function.Name))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(line.Function.Filename))
		binary.LittleEndian.PutUint64(buf[:], uint64(line.Line))
		_, _ = h.Write(buf[:])
	}
	if !symbolized {
		return 0
	}
	return h.Sum64()
}

func (ps *Profiles) upload(serviceName string, labels Labels, p *profile.Profile) error {
	u := *ps.endpoint
	q := u.Query()
	for k, v := range labels {
		q.Set(k, v)
	}
	q.Set("service.name", serviceName)
	u.RawQuery = q.Encode()

	buf := bytes.NewBuffer(nil)
	err := p.Write(buf)
	if err != nil {
		return err
	}

	req, err := http.NewRequest(http.MethodPost, u.String(), buf)
	if err != nil {
		return err
	}

	common.SetAuthHeaders(req, ps.apiKey)

	resp, err := ps.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%d: %s", resp.StatusCode, string(respBody))
	}

	return nil
}

func (ps *Profiles) discoverFromPods() {
	for e := range ps.k8sPodEvents {
		switch e.Type {
		case k8s.PodEventTypeAdd, k8s.PodEventTypeChange:
			target := TargetFromPod(e.Pod)
			if target == nil {
				if t := TargetFromPod(e.Old); t != nil {
					ps.delTarget(t)
				}
				continue
			}
			ps.targetsLock.Lock()
			t := ps.targets[target.Address]
			ps.targetsLock.Unlock()
			switch {
			case t == nil:
				ps.addTarget(target)
			case t.Equal(target):
				continue
			default:
				ps.delTarget(t)
				ps.addTarget(target)
			}

		case k8s.PodEventTypeDelete:
			target := TargetFromPod(e.Pod)
			if target == nil {
				continue
			}
			ps.delTarget(target)
		}
	}
}

func (ps *Profiles) addTarget(target *Target) {
	ps.targetsLock.Lock()
	defer ps.targetsLock.Unlock()
	klog.Infof("new target: %s", target)
	ps.targets[target.Address] = target
}

func (ps *Profiles) delTarget(target *Target) {
	ps.targetsLock.Lock()
	defer ps.targetsLock.Unlock()

	t := ps.targets[target.Address]
	if t != nil {
		labelsHash := t.Labels.Hash()
		ps.prevCacheLock.Lock()
		defer ps.prevCacheLock.Unlock()
		for key := range ps.prevCache {
			if t.ServiceName == key.ServiceName && labelsHash == key.LabelsHash {
				delete(ps.prevCache, key)
			}
		}
	}
	klog.Infof("removing target: %s", target)
	delete(ps.targets, target.Address)
}
