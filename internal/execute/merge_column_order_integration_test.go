// OndatraSQL - A data pipeline runtime for DuckDB and DuckLake
// Copyright (C) 2026 Marcus Hernandez
// Licensed under the GNU AGPL v3 - see LICENSE file

//go:build integration

package execute_test

import (
	"testing"

	"github.com/ondatra-labs/ondatrasql/internal/testutil"
)

// TestRun_Merge_InsertMatchesColumnsByName is the regression test for
// INFRA-1613. A merge model whose existing target has the same columns in a
// different order must still land every value in the column of the same name,
// for matched rows (UPDATE) and new rows (INSERT).
//
// The target is created by run 1 in order (id, flag, name). Run 2 changes the
// merge model's SELECT order to (id, name, flag); the changed SQL hash makes
// that run a backfill, which uses INSERT ... BY NAME and keeps the target's
// original column order. Run 3 repeats run 2's SQL with new upstream data, so
// the runner takes the incremental MERGE path, where merge.sql's
// `WHEN NOT MATCHED THEN INSERT *` used to bind source columns by position:
// flag would receive the VARCHAR name and DuckDB rejected the row
// ("Could not convert string ... to BOOL").
func TestRun_Merge_InsertMatchesColumnsByName(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode")
	}
	p := testutil.NewProject(t)
	const seed = "raw/merge_seed.sql"
	const model = "mart/merge_by_name.sql"

	// Run 1: create the target in order id, flag, name.
	p.AddModel(seed, `-- @kind: table
SELECT 1 AS id, true AS flag, 'first' AS name
UNION ALL SELECT 2 AS id, false AS flag, 'second' AS name
`)
	runModel(t, p, seed)
	p.AddModel(model, `-- @kind: merge
-- @unique_key: id
SELECT id, flag, name FROM raw.merge_seed
`)
	r1 := runModel(t, p, model)
	if r1.RunType != "backfill" {
		t.Fatalf("run 1: expected backfill, got %s", r1.RunType)
	}

	// Run 2: the same columns in a different order. The changed SQL hash
	// backfills into the existing (id, flag, name) target.
	p.AddModel(model, `-- @kind: merge
-- @unique_key: id
SELECT id, name, flag FROM raw.merge_seed
`)
	r2 := runModel(t, p, model)
	if r2.RunType != "backfill" {
		t.Fatalf("run 2: expected backfill after the SQL change, got %s", r2.RunType)
	}

	// Run 3: unchanged merge SQL, with id 1 updated and id 3 new upstream.
	// This run takes the incremental MERGE path.
	p.AddModel(seed, `-- @kind: table
SELECT 1 AS id, false AS flag, 'updated' AS name
UNION ALL SELECT 2 AS id, false AS flag, 'second' AS name
UNION ALL SELECT 3 AS id, true AS flag, 'third' AS name
`)
	runModel(t, p, seed)
	r3 := runModel(t, p, model)
	if r3.RunType != "incremental" {
		t.Fatalf("run 3: expected incremental, got %s", r3.RunType)
	}
	if len(r3.Errors) > 0 {
		t.Fatalf("run 3 errors: %v", r3.Errors)
	}

	if got := mustQuery(t, p, "SELECT COUNT(*) FROM mart.merge_by_name"); got != "3" {
		t.Fatalf("row count = %s, want 3", got)
	}

	// Matched row: both non-key columns must come from the source by name.
	if got := mustQuery(t, p, "SELECT flag::VARCHAR || '|' || name FROM mart.merge_by_name WHERE id = 1"); got != "false|updated" {
		t.Errorf("matched row id=1 = %q, want %q (values bound by position, not name)", got, "false|updated")
	}
	// New row: inserted by name.
	if got := mustQuery(t, p, "SELECT flag::VARCHAR || '|' || name FROM mart.merge_by_name WHERE id = 3"); got != "true|third" {
		t.Errorf("new row id=3 = %q, want %q (values bound by position, not name)", got, "true|third")
	}
	// Untouched row stays as it was.
	if got := mustQuery(t, p, "SELECT flag::VARCHAR || '|' || name FROM mart.merge_by_name WHERE id = 2"); got != "false|second" {
		t.Errorf("untouched row id=2 = %q, want %q", got, "false|second")
	}
}
