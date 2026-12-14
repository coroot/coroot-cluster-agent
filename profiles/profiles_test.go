package profiles

import (
	"fmt"
	"math/rand/v2"
	"os"
	"testing"

	"github.com/google/pprof/profile"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var heapSampleTypes = []string{"alloc_objects", "alloc_space", "inuse_objects", "inuse_space"}

type testSample struct {
	stack  []*profile.Location
	bytes  int64
	values []int64
}

type testProfile struct {
	functions map[string]*profile.Function
	locations map[string]*profile.Location
}

func newTestProfile() *testProfile {
	return &testProfile{functions: map[string]*profile.Function{}, locations: map[string]*profile.Location{}}
}

// loc returns a single-line location of function name in file at line, reusing it like pprof does.
func (tp *testProfile) loc(name, file string, line int64) *profile.Location {
	key := fmt.Sprintf("%s\x00%s\x00%d", name, file, line)
	if l := tp.locations[key]; l != nil {
		return l
	}
	fkey := name + "\x00" + file
	f := tp.functions[fkey]
	if f == nil {
		f = &profile.Function{ID: uint64(len(tp.functions) + 1), Name: name, Filename: file}
		tp.functions[fkey] = f
	}
	l := &profile.Location{ID: uint64(len(tp.locations) + 1), Line: []profile.Line{{Function: f, Line: line}}}
	tp.locations[key] = l
	return l
}

func (tp *testProfile) heap(samples ...testSample) *profile.Profile {
	p := &profile.Profile{}
	for _, t := range heapSampleTypes {
		unit := "count"
		if t == "alloc_space" || t == "inuse_space" {
			unit = "bytes"
		}
		p.SampleType = append(p.SampleType, &profile.ValueType{Type: t, Unit: unit})
	}
	for _, s := range samples {
		p.Sample = append(p.Sample, &profile.Sample{
			Location: s.stack,
			Value:    append([]int64(nil), s.values...),
			NumLabel: map[string][]int64{"bytes": {s.bytes}},
		})
	}
	for _, f := range tp.functions {
		p.Function = append(p.Function, f)
	}
	for _, l := range tp.locations {
		p.Location = append(p.Location, l)
	}
	return p
}

func sums(p *profile.Profile) []int64 {
	res := make([]int64, len(p.SampleType))
	for _, s := range p.Sample {
		for i, v := range s.Value {
			res[i] += v
		}
	}
	return res
}

func newTestProfiles() *Profiles {
	return &Profiles{prevCache: map[ProfileKey]map[uint64]int64{}}
}

var testLabels = Labels{"pod": "api-0"}

func TestDiffMergesSamplesOfTheSameStack(t *testing.T) {
	tp := newTestProfile()
	a := []*profile.Location{tp.loc("alloc", "a.go", 10), tp.loc("main", "main.go", 5)}
	b := []*profile.Location{tp.loc("other", "b.go", 20), tp.loc("main", "main.go", 5)}
	p := tp.heap(
		// Go keeps a sample per allocation size of the same stack.
		testSample{stack: a, bytes: 16, values: []int64{10, 160, 1, 16}},
		testSample{stack: a, bytes: 32, values: []int64{20, 640, 2, 64}},
		testSample{stack: b, bytes: 8, values: []int64{5, 40, 5, 40}},
		testSample{stack: a, bytes: 64, values: []int64{1, 64, 1, 64}},
	)
	before := sums(p)

	newTestProfiles().diff("svc", testLabels, SourceGo, GoProfileHeap, p)

	assert.Equal(t, before, sums(p))
	require.Len(t, p.Sample, 2)
	assert.Equal(t, []int64{31, 864, 4, 144}, p.Sample[0].Value)
	assert.Equal(t, []int64{5, 40, 5, 40}, p.Sample[1].Value)
	assert.Equal(t, "go:heap_alloc_space:bytes", p.SampleType[1].Type)
	assert.Equal(t, "go:heap_inuse_space:bytes", p.SampleType[3].Type)
}

func TestDiffDoesNotMergeDifferentStacks(t *testing.T) {
	tp := newTestProfile()
	p := tp.heap(
		testSample{stack: []*profile.Location{tp.loc("ab", "c.go", 1)}, values: []int64{1, 1, 1, 1}},
		testSample{stack: []*profile.Location{tp.loc("a", "bc.go", 1)}, values: []int64{1, 1, 1, 1}},
		testSample{stack: []*profile.Location{tp.loc("a", "bc.go", 2)}, values: []int64{1, 1, 1, 1}},
		testSample{stack: []*profile.Location{tp.loc("a", "bc.go", 1), tp.loc("a", "bc.go", 2)}, values: []int64{1, 1, 1, 1}},
		testSample{stack: []*profile.Location{tp.loc("a", "bc.go", 2), tp.loc("a", "bc.go", 1)}, values: []int64{1, 1, 1, 1}},
	)
	newTestProfiles().diff("svc", testLabels, SourceGo, GoProfileHeap, p)
	assert.Len(t, p.Sample, 5)
}

func TestDiffSubtractsCumulativeValuesOnly(t *testing.T) {
	tp := newTestProfile()
	a := []*profile.Location{tp.loc("alloc", "a.go", 10)}
	b := []*profile.Location{tp.loc("other", "b.go", 20)}
	ps := newTestProfiles()

	first := tp.heap(
		testSample{stack: a, bytes: 16, values: []int64{10, 160, 4, 64}},
		testSample{stack: a, bytes: 32, values: []int64{10, 320, 1, 32}},
		testSample{stack: b, bytes: 8, values: []int64{5, 40, 5, 40}},
	)
	ps.diff("svc", testLabels, SourceGo, GoProfileHeap, first)
	// The first scrape has nothing to subtract.
	assert.Equal(t, []int64{25, 520, 10, 136}, sums(first))

	second := tp.heap(
		testSample{stack: a, bytes: 16, values: []int64{12, 192, 3, 48}},
		testSample{stack: a, bytes: 32, values: []int64{15, 480, 2, 64}},
		testSample{stack: b, bytes: 8, values: []int64{5, 40, 0, 0}},
	)
	ps.diff("svc", testLabels, SourceGo, GoProfileHeap, second)
	require.Len(t, second.Sample, 2)
	// alloc_* is the growth since the previous scrape, inuse_* is reported as is.
	assert.Equal(t, []int64{7, 192, 5, 112}, second.Sample[0].Value)
	assert.Equal(t, []int64{0, 0, 0, 0}, second.Sample[1].Value)

	// Another target of the same service has its own previous values.
	other := tp.heap(testSample{stack: a, bytes: 16, values: []int64{3, 48, 3, 48}})
	ps.diff("svc", Labels{"pod": "api-1"}, SourceGo, GoProfileHeap, other)
	assert.Equal(t, []int64{3, 48, 3, 48}, other.Sample[0].Value)
}

func TestDiffReportsCurrentValueAfterCounterReset(t *testing.T) {
	tp := newTestProfile()
	a := []*profile.Location{tp.loc("alloc", "a.go", 10)}
	ps := newTestProfiles()

	ps.diff("svc", testLabels, SourceGo, GoProfileHeap, tp.heap(testSample{stack: a, values: []int64{100, 1600, 1, 16}}))

	restarted := tp.heap(testSample{stack: a, values: []int64{30, 480, 2, 32}})
	ps.diff("svc", testLabels, SourceGo, GoProfileHeap, restarted)
	assert.Equal(t, []int64{30, 480, 2, 32}, restarted.Sample[0].Value)

	next := tp.heap(testSample{stack: a, values: []int64{40, 640, 2, 32}})
	ps.diff("svc", testLabels, SourceGo, GoProfileHeap, next)
	assert.Equal(t, []int64{10, 160, 2, 32}, next.Sample[0].Value)
}

func TestDiffForgetsStacksMissingFromTheProfile(t *testing.T) {
	tp := newTestProfile()
	a := []*profile.Location{tp.loc("alloc", "a.go", 10)}
	b := []*profile.Location{tp.loc("other", "b.go", 20)}
	ps := newTestProfiles()

	ps.diff("svc", testLabels, SourceGo, GoProfileHeap, tp.heap(
		testSample{stack: a, values: []int64{10, 100, 1, 10}},
		testSample{stack: b, values: []int64{50, 500, 5, 50}},
	))
	ps.diff("svc", testLabels, SourceGo, GoProfileHeap, tp.heap(
		testSample{stack: a, values: []int64{20, 200, 1, 10}},
	))
	for key, prev := range ps.prevCache {
		assert.Len(t, prev, 1, key.ProfileType)
	}
	assert.Len(t, ps.prevCache, 2)

	// b is back with a counter below the forgotten value: it is a new stack, not a reset.
	third := tp.heap(
		testSample{stack: a, values: []int64{25, 250, 1, 10}},
		testSample{stack: b, values: []int64{7, 70, 7, 70}},
	)
	ps.diff("svc", testLabels, SourceGo, GoProfileHeap, third)
	assert.Equal(t, []int64{5, 50, 1, 10}, third.Sample[0].Value)
	assert.Equal(t, []int64{7, 70, 7, 70}, third.Sample[1].Value)
}

// syntheticHeapProfile mimics a heap profile of a long-running Go service:
// about half of the samples repeat a stack with another allocation size.
func syntheticHeapProfile(stacks int) *profile.Profile {
	r := rand.New(rand.NewPCG(1, 2))
	tp := newTestProfile()
	functions := stacks / 4
	locations := make([]*profile.Location, 0, stacks*2/5)
	for range cap(locations) {
		fn := r.IntN(functions)
		locations = append(locations, tp.loc(
			fmt.Sprintf("github.com/example/service/internal/pkg%d.(*Handler%d).Method%d", fn%97, fn%13, fn),
			fmt.Sprintf("/go/src/github.com/example/service/internal/pkg%d/file%d.go", fn%97, fn%7),
			int64(10+r.IntN(500)),
		))
	}
	var samples []testSample
	for range stacks {
		stack := make([]*profile.Location, 12+r.IntN(14))
		for j := range stack {
			stack[j] = locations[r.IntN(len(locations))]
		}
		for range 1 + r.IntN(3) {
			size := int64(16 << r.IntN(10))
			objects := int64(1 + r.IntN(1000))
			inuse := objects / int64(1+r.IntN(10))
			samples = append(samples, testSample{stack: stack, bytes: size, values: []int64{objects, objects * size, inuse, inuse * size}})
		}
	}
	return tp.heap(samples...)
}

// BenchmarkDiff measures diff on a synthetic heap profile, or on a real one
// from the file set in PROFILES_BENCH_HEAP (e.g. curl http://<pod>/debug/pprof/heap).
func BenchmarkDiff(b *testing.B) {
	var base *profile.Profile
	if f := os.Getenv("PROFILES_BENCH_HEAP"); f != "" {
		data, err := os.ReadFile(f)
		require.NoError(b, err)
		base, err = profile.ParseData(data)
		require.NoError(b, err)
	} else {
		base = syntheticHeapProfile(20000)
	}
	b.Logf("samples: %d, locations: %d", len(base.Sample), len(base.Location))
	ps := newTestProfiles()
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		p := base.Copy()
		b.StartTimer()
		ps.diff("svc", testLabels, SourceGo, GoProfileHeap, p)
	}
}
