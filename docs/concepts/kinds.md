---
description: Why OndatraSQL has five model kinds and when to choose each one.
draft: false
title: Model Kinds
weight: 3
---
The `@kind` directive controls how your table is built and updated. There are five kinds because different data has different update needs. This page helps you understand when to pick which one.

## The core question: rebuild or update?

The simplest thing is to rebuild the entire table every time. That's `@kind: table` — clear the table and repopulate from your query. It's always correct because the output always matches your SQL. But it's expensive for large tables.

The alternative is to update incrementally: only process what changed. But that requires knowing *what* changed, and different data shapes need different strategies. That's why the kinds exist.

All kinds except `scd2` support `@push` for outbound sync. The runtime exposes raw DuckLake change types to your push function, so your Starlark code decides how to handle each type.

## table — the safe default

When you don't know what to pick, use `table`. It rebuilds when your upstream data changes and skips when nothing changed. This is the right choice for aggregates, staging layers, lookup tables — anything where a full rebuild is fast enough and you want the simplest mental model.

With `@push`, table kind pushes change events from `table_changes()` — `delete` events from the truncate and `insert` events for the new rows. For a simple full replace, your push function can filter to inserts only. For small reference tables this works well.

## append — for data that only grows

Event logs, fact tables, audit trails — data that arrives and never changes. New rows are added, old rows are never touched. OndatraSQL uses DuckLake time-travel to automatically rewrite your query so it returns only rows added since last run.

With `@push`, push receives only `insert` change types — straightforward.

The tradeoff you should know about: if a source row gets corrected after ingestion, the correction won't propagate. Append treats history as immutable. If you need corrections to flow through, use `merge` instead.

## merge — one row per entity

This is the classic CRM sync pattern: one row per customer, one row per product, one row per order. Merge upserts by `@unique_key` using a `MERGE INTO` statement — it updates existing rows and inserts new ones. Columns are matched by name, so the `SELECT` list can be in a different order from the existing target table (for example after schema evolution appends a new column to the target while the model places it mid-select).

With `@push`, push receives `insert` for new rows and `update_postimage` for changed rows. Your Starlark code can map these to POST and PATCH calls respectively. You also get `update_preimage` if you need the row's previous state (useful for conditional updates or audit logging).

Note: merge doesn't detect rows that disappeared from your source query. If you need mirror sync (deletes included), use `tracked` instead.

## tracked — when one entity spans multiple rows

Here's the problem merge can't solve: an invoice has line items. An OCR result has extracted fields. A survey has responses. Multiple rows represent one logical object, and you need to push all of them together when *any* of them changes.

Tracked groups your rows by `@group_key`, computes a content hash per group, and only writes groups whose hash changed. It materializes via DELETE+INSERT, so `table_changes()` produces `delete` and `insert` events. Composite keys are supported: `@group_key: region, year`.

With `@push`, your push function receives `delete` and `insert` events grouped by key. If a key has both deletes and inserts, it's an update. If only deletes, the entity was truly removed. This gives you full mirror sync — including deletes.

When the source is a lib, a 0-row fetch defaults to "no change" — target rows are preserved rather than deleted. A lib that fully enumerates its source and treats an empty fetch as "everything is gone" must opt in to deletion via `empty_result` in the fetch return; see [Fetch Contract](/reference/lib-functions/fetch-contract/#empty-fetches-and-tracked).

The tradeoff: tracked adds a `_content_hash` column and does full-state comparison per group, which is more expensive than merge's row-level CDC. But for the use cases where you need it — grouped data, document extraction, line-item APIs — there's no simpler alternative.

## scd2 — keeping history

SCD2 (Slowly Changing Dimension Type 2) keeps every version of a row. When a product's price changes, the old row gets a `valid_to_snapshot` and a new row is inserted with `is_current = true`. If you're doing dimensional modeling for BI, this is the standard technique.

Each version carries five columns next to the model's own:

| Column | Holds |
|---|---|
| `valid_from_snapshot` | The DuckLake snapshot the version was written from |
| `valid_to_snapshot` | The last snapshot the version was current in; NULL while it is current |
| `is_current` | `true` for the current version of each key |
| `valid_from_at` | When the write that created the version began |
| `valid_to_at` | When the write that closed the version began; NULL while it is current |

The five names are reserved in an `scd2` model. `valid_from_snapshot`, `valid_to_snapshot` and `is_current` in the model's result are dropped. `valid_from_at` or `valid_to_at` in the result fails the run, since dropping a column of your own by that name would overwrite it with run times: rename it, or leave it out with `SELECT * EXCLUDE (valid_from_at, valid_to_at)` when reading another scd2 table. A target built by an earlier version that still holds such a column of the model's own fails the same way until the column is renamed or dropped.

Use the timestamps to date a version. `ducklake_expire_snapshots` removes old snapshots together with their times, so a snapshot id older than the retention can no longer be dated, while `valid_from_at` and `valid_to_at` stay.

A target built before the timestamp columns existed gets them on its next run, which rewrites the table once to fill them in. Those older versions are dated with the commit time of the snapshot that wrote or closed them, a moment after the write began. Versions whose snapshots have already expired keep NULL.

Changing the model keeps the history too: the rebuild closes the rows the change affects and adds new versions, instead of starting over. A changed `@unique_key` or a change of kind still starts over; see [SCD2 rebuilds](/reference/pipeline/run-types/#scd2-rebuilds).

`@push` is not supported with scd2. To push current state to an external system, use `@kind: table` with `WHERE is_current = true` in a separate sync model.

When the source is a lib, a 0-row fetch defaults to "no change" — current versions are preserved rather than closed. A lib that fully enumerates its source and treats an empty fetch as "everything is gone" must opt in to closing all current versions via `empty_result: "delete_missing"` in the fetch return; see [Fetch Contract](/reference/lib-functions/fetch-contract/#empty-fetches-and-tracked).

## How to choose

Ask yourself:

- **Do I need the simplest thing?** → `table`
- **Does the data only grow?** → `append`
- **Is it one row per entity?** → `merge`
- **Is it multiple rows per entity?** → `tracked`
- **Do I need historical versions?** → `scd2`

The per-kind directive compatibility and storage hints are in the [Directives reference](/reference/pipeline/directives/).