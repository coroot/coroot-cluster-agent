package postgres

import (
	"context"
	"database/sql"

	"github.com/coroot/coroot-cluster-agent/common"
	"github.com/coroot/logger"
)

const bloatTopN = 20

type bloatEntry struct {
	Schema string
	Table  string
	Index  string
	Bytes  float64
}

type dbBloat struct {
	TableTotal float64
	IndexTotal float64
	TopTables  []bloatEntry
	TopIndexes []bloatEntry
}

// bloat = actual size − expected size, where
// expected = live tuples * (per-tuple overhead (24 B) + average row width from pg_stats)
const tableBloatQuery = `
SELECT n.nspname, c.relname, greatest(0,
	pg_relation_size(c.oid) - (c.reltuples * (24 + w.width))::bigint)
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN LATERAL (
	SELECT sum((1 - coalesce(s.null_frac, 0)) * coalesce(s.avg_width, 0)) AS width
	FROM pg_attribute a
	LEFT JOIN pg_stats s ON s.schemaname = n.nspname AND s.tablename = c.relname AND s.attname = a.attname AND NOT s.inherited
	WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
	HAVING count(s.attname) = count(*)
) w ON true
WHERE c.relkind = 'r' AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast') AND c.reltuples > 0 AND w.width IS NOT NULL`

const indexBloatQuery = `
SELECT n.nspname, ct.relname, ci.relname, greatest(0,
	pg_relation_size(ci.oid) - (ci.reltuples * (12 + k.width))::bigint)
FROM pg_index i
JOIN pg_class ci ON ci.oid = i.indexrelid
JOIN pg_class ct ON ct.oid = i.indrelid
JOIN pg_namespace n ON n.oid = ct.relnamespace
JOIN pg_am am ON am.oid = ci.relam AND am.amname = 'btree'
LEFT JOIN LATERAL (
	SELECT sum((1 - coalesce(s.null_frac, 0)) * coalesce(s.avg_width, 0)) AS width
	FROM unnest(string_to_array(i.indkey::text, ' ')::int[]) AS col(attnum)
	JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = col.attnum
	LEFT JOIN pg_stats s ON s.schemaname = n.nspname AND s.tablename = ct.relname AND s.attname = a.attname AND NOT s.inherited
	HAVING count(s.attname) = i.indnatts
) k ON true
WHERE n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast') AND ci.reltuples > 0 AND k.width IS NOT NULL`

func collectBloat(ctx context.Context, db *sql.DB, log logger.Logger) *dbBloat {
	b := &dbBloat{}

	if rows, err := db.QueryContext(ctx, tableBloatQuery); err != nil {
		log.Warning("table bloat estimation:", err)
	} else {
		for rows.Next() {
			var e bloatEntry
			if err := rows.Scan(&e.Schema, &e.Table, &e.Bytes); err != nil {
				log.Warning("scan table bloat:", err)
				continue
			}
			b.TableTotal += e.Bytes
			if e.Bytes > 0 {
				b.TopTables = append(b.TopTables, e)
			}
		}
		rows.Close()
	}
	b.TopTables = common.TopN(b.TopTables, bloatTopN, func(a, b bloatEntry) bool { return a.Bytes > b.Bytes })

	if rows, err := db.QueryContext(ctx, indexBloatQuery); err != nil {
		log.Warning("index bloat estimation:", err)
	} else {
		for rows.Next() {
			var e bloatEntry
			if err := rows.Scan(&e.Schema, &e.Table, &e.Index, &e.Bytes); err != nil {
				log.Warning("scan index bloat:", err)
				continue
			}
			b.IndexTotal += e.Bytes
			if e.Bytes > 0 {
				b.TopIndexes = append(b.TopIndexes, e)
			}
		}
		rows.Close()
	}
	b.TopIndexes = common.TopN(b.TopIndexes, bloatTopN, func(a, b bloatEntry) bool { return a.Bytes > b.Bytes })

	return b
}
