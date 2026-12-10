package postgres

import (
	"database/sql"
	"os"
	"testing"

	_ "github.com/lib/pq"
)

// Run against a disposable PostgreSQL database as a superuser.
func TestBloatStatisticsVisibility(t *testing.T) {
	dsn := os.Getenv("COROOT_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("COROOT_TEST_POSTGRES_DSN is not set")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	exec := func(q string) {
		t.Helper()
		if _, err := tx.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE SCHEMA coroot_bloat_regression")
	exec("CREATE ROLE coroot_bloat_regression_monitor")
	exec("GRANT pg_monitor TO coroot_bloat_regression_monitor")
	exec("GRANT USAGE ON SCHEMA coroot_bloat_regression TO coroot_bloat_regression_monitor")
	exec("CREATE TABLE coroot_bloat_regression.sample (id int, payload text)")
	exec("INSERT INTO coroot_bloat_regression.sample SELECT n, md5(n::text) FROM generate_series(1,1000) n")
	exec("CREATE INDEX plain_idx ON coroot_bloat_regression.sample(id)")
	exec("CREATE INDEX expression_idx ON coroot_bloat_regression.sample(lower(payload))")
	exec("ANALYZE coroot_bloat_regression.sample")
	check := func(wantTables, wantIndexes int) {
		t.Helper()
		exec("SET LOCAL ROLE coroot_bloat_regression_monitor")
		for _, tc := range []struct {
			query string
			index bool
			want  int
		}{{tableBloatQuery, false, wantTables}, {indexBloatQuery, true, wantIndexes}} {
			rows, err := tx.Query(tc.query)
			if err != nil {
				t.Fatal(err)
			}
			count := 0
			for rows.Next() {
				var schema, table, index string
				var size int64
				if tc.index {
					err = rows.Scan(&schema, &table, &index, &size)
				} else {
					err = rows.Scan(&schema, &table, &size)
				}
				if err != nil {
					rows.Close()
					t.Fatal(err)
				}
				if schema == "coroot_bloat_regression" {
					count++
					if tc.index && index != "plain_idx" {
						rows.Close()
						t.Fatalf("unexpected index %s", index)
					}
				}
			}
			err = rows.Err()
			rows.Close()
			if err != nil {
				t.Fatal(err)
			}
			if count != tc.want {
				t.Fatalf("index=%v: got %d estimates, want %d", tc.index, count, tc.want)
			}
		}
		exec("RESET ROLE")
	}
	check(0, 0)
	exec("GRANT SELECT (id) ON coroot_bloat_regression.sample TO coroot_bloat_regression_monitor")
	check(0, 1)
	exec("GRANT SELECT ON coroot_bloat_regression.sample TO coroot_bloat_regression_monitor")
	check(1, 1)
}
