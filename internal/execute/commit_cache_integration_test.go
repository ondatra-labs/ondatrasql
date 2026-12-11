// OndatraSQL - A data pipeline runtime for DuckDB and DuckLake
// Copyright (C) 2026 Marcus Hernandez
// Licensed under the GNU AGPL v3 - see LICENSE file

//go:build integration

package execute_test

import (
	"fmt"
	"testing"

	"github.com/ondatra-labs/ondatrasql/internal/backfill"
	"github.com/ondatra-labs/ondatrasql/internal/testutil"
)

// snapshotRows renders snapshots() and the commit cache in one text form so
// the two can be compared row for row.
const commitRowSQL = `SELECT COALESCE(string_agg(concat_ws(' | ', snapshot_id, snapshot_time::VARCHAR,
	COALESCE(author, '<null>'), COALESCE(commit_message, '<null>'),
	COALESCE(commit_extra_info::VARCHAR, '<null>')), chr(10) ORDER BY snapshot_id), '')
	FROM %s`

func assertCacheMatchesSnapshots(t *testing.T, p *testutil.Project) {
	t.Helper()
	table, cur, err := p.Sess.RefreshModelCommits("lake")
	if err != nil {
		t.Fatalf("refresh commit cache: %v", err)
	}
	want, err := p.Sess.QueryValue(fmt.Sprintf(commitRowSQL, "lake.snapshots()"))
	if err != nil {
		t.Fatalf("read snapshots(): %v", err)
	}
	got, err := p.Sess.QueryValue(fmt.Sprintf(commitRowSQL,
		fmt.Sprintf("(SELECT * FROM temp.main.%s WHERE snapshot_id <= %d)", table, cur)))
	if err != nil {
		t.Fatalf("read commit cache: %v", err)
	}
	if got != want {
		t.Fatalf("commit cache differs from snapshots()\ncache:\n%s\nsnapshots():\n%s", got, want)
	}
}

// The cache must answer exactly what snapshots() answers, after the first
// load, after every later commit and after snapshots expire, on both the
// DuckLake 1.0 catalog format and the current one.
func TestCommitCache_MatchesSnapshots(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode")
	}
	for _, tc := range []struct {
		name       string
		newProject func(*testing.T) *testutil.Project
		fallback   bool
	}{
		{"ducklake10", testutil.NewProjectOnDuckLake10, false},
		{"current", testutil.NewProject, false},
		{"ducklake10-snapshots-fallback", testutil.NewProjectOnDuckLake10, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := tc.newProject(t)
			if tc.fallback {
				if err := p.Sess.ForceCommitCacheFallbackForTest("lake"); err != nil {
					t.Fatalf("force fallback: %v", err)
				}
			}
			p.AddModel("staging/a.sql", "-- @kind: append\nSELECT 1 AS id\n")
			p.AddModel("staging/b.sql", "-- @kind: append\nSELECT 2 AS id\n")

			runModel(t, p, "staging/a.sql")
			assertCacheMatchesSnapshots(t, p)
			direct, probed := p.Sess.CommitCacheDirectForTest("lake")
			if !probed {
				t.Fatal("commit cache was never probed")
			}
			// A DuckLake format the direct read does not recognise falls back
			// to snapshots() silently; this makes that visible when DuckLake
			// changes its metadata layout.
			if direct == tc.fallback {
				t.Errorf("direct metadata read = %v, want %v", direct, !tc.fallback)
			}

			// Later commits are appended.
			runModel(t, p, "staging/b.sql")
			runModel(t, p, "staging/a.sql")
			assertCacheMatchesSnapshots(t, p)

			// A refresh inside a transaction that rolls back loses its rows
			// with the rollback; the next refresh must fetch them again.
			runModel(t, p, "staging/b.sql")
			if err := p.Sess.Exec("BEGIN"); err != nil {
				t.Fatalf("begin: %v", err)
			}
			if _, _, err := p.Sess.RefreshModelCommits("lake"); err != nil {
				t.Fatalf("refresh inside transaction: %v", err)
			}
			if err := p.Sess.Exec("ROLLBACK"); err != nil {
				t.Fatalf("rollback: %v", err)
			}
			assertCacheMatchesSnapshots(t, p)

			// Expiring a snapshot the cache holds must drop it from the cache.
			first, err := p.Sess.QueryValue(`SELECT min(snapshot_id) FROM lake.snapshots()
				WHERE commit_extra_info->>'model' = 'staging.a'`)
			if err != nil {
				t.Fatalf("find first commit: %v", err)
			}
			if err := p.Sess.Exec("CALL ducklake_expire_snapshots('lake', versions => [" + first + "])"); err != nil {
				t.Fatalf("expire snapshot %s: %v", first, err)
			}
			assertCacheMatchesSnapshots(t, p)

			// The per-model lookups agree with the macros they replace.
			for _, m := range []string{"staging.a", "STAGING.B", "staging.none"} {
				wantInfo, err := p.Sess.QueryValue(fmt.Sprintf("SELECT ondatra_get_commit_info('%s')", m))
				if err != nil {
					t.Fatalf("macro commit info %s: %v", m, err)
				}
				gotInfo, err := p.Sess.LatestModelCommit("lake", m, "commit_extra_info")
				if err != nil {
					t.Fatalf("cached commit info %s: %v", m, err)
				}
				if gotInfo != wantInfo {
					t.Errorf("%s commit info: cache %q, macro %q", m, gotInfo, wantInfo)
				}
				wantTime, err := p.Sess.QueryValue(fmt.Sprintf(`SELECT snapshot_time::VARCHAR FROM lake.snapshots()
					WHERE LOWER(commit_extra_info->>'model') = LOWER('%s') ORDER BY snapshot_id DESC LIMIT 1`, m))
				if err != nil {
					t.Fatalf("snapshots() time %s: %v", m, err)
				}
				gotTime, err := p.Sess.LatestModelCommit("lake", m, "snapshot_time::VARCHAR")
				if err != nil {
					t.Fatalf("cached time %s: %v", m, err)
				}
				if gotTime != wantTime {
					t.Errorf("%s last run time: cache %q, snapshots() %q", m, gotTime, wantTime)
				}
			}

			wantDown, err := p.Sess.QueryRows("SELECT * FROM ondatra_get_downstream('staging.a')")
			if err != nil {
				t.Fatalf("macro downstream: %v", err)
			}
			gotDown, err := backfill.GetDownstreamModels(p.Sess, "staging.a")
			if err != nil {
				t.Fatalf("cached downstream: %v", err)
			}
			if fmt.Sprint(gotDown) != fmt.Sprint(wantDown) {
				t.Errorf("downstream of staging.a: cache %v, macro %v", gotDown, wantDown)
			}
		})
	}
}

// local.sql's prev_model_snapshot (now read from ondatra_model_commits) must
// be the model's second-latest commit, as the snapshots() version was.
func TestCommitCache_PrevModelSnapshotVariable(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode")
	}
	p := testutil.NewProjectOnDuckLake10(t)
	p.AddModel("staging/a.sql", "-- @kind: append\nSELECT 1 AS id\n")
	runModel(t, p, "staging/a.sql")
	runModel(t, p, "staging/a.sql")
	runModel(t, p, "staging/a.sql")

	want, err := p.Sess.QueryValue(`SELECT snapshot_id FROM (
		SELECT snapshot_id, ROW_NUMBER() OVER (ORDER BY snapshot_id DESC) AS rn
		FROM lake.snapshots() WHERE commit_extra_info->>'model' = 'staging.a') WHERE rn = 2`)
	if err != nil {
		t.Fatalf("expected prev snapshot: %v", err)
	}
	if err := p.Sess.LoadPerModelVars(p.Dir+"/config", "staging.a", "lake"); err != nil {
		t.Fatalf("load per-model vars: %v", err)
	}
	got, err := p.Sess.QueryValue("SELECT getvariable('prev_model_snapshot')")
	if err != nil {
		t.Fatalf("read prev_model_snapshot: %v", err)
	}
	if got != want || got == "" || got == "0" {
		t.Fatalf("prev_model_snapshot = %q, want %q", got, want)
	}
}
