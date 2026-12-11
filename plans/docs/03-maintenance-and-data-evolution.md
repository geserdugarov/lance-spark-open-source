# Maintenance and data evolution

## Refreshing and optimizing an index

After an append, an index can cover only part of the table. Use
`SHOW INDEXES` to inspect its logical name, segment count and estimated
coverage. The available operations differ in both the work they schedule
and what they publish. [Index statistics](../../docs/src/operations/ddl/show-indexes.md)

| Operation | Inputs and execution | Result |
| --- | --- | --- |
| Re-run `ALTER TABLE … CREATE INDEX` | Spark builds over the fragments present at the planning version. | Publish a full build under the name. |
| `ALTER TABLE … REFRESH INDEX` | For a supported scalar index, the driver subtracts existing coverage from live fragment IDs. Executors build groups of uncovered fragments. | Extend coverage. A fully covered index returns zero and skips the build. |
| `ALTER TABLE … OPTIMIZE INDEX` | On the driver, call `Dataset.optimizeIndices` for the named index. `num_indices_to_merge` controls merging. | Build missing coverage and optionally consolidate segments. The SQL result includes counts before and after maintenance. |

The refresh planner resolves the existing field and method and pins the
worker reads. The publisher rechecks the live target and compatibility with
retained segments before committing. A second same-name refresh can race it.
A drop can also land between the last check and commit. The connector does
not persist a job record from which a new driver could resume publication.
For FTS, the new segments need the matching tokenizer settings. [Refresh and concurrency limits](../../docs/src/operations/ddl/refresh-index.md) · [Refresh implementation](../../lance-spark-base_2.12/src/main/scala/org/apache/spark/sql/execution/datasources/v2/RefreshIndexExec.scala) · [Index optimization](../../lance-spark-base_2.12/src/main/scala/org/apache/spark/sql/execution/datasources/v2/OptimizeIndexExec.scala)

## Compacting data fragments

```sql
OPTIMIZE lance.db.events WITH (target_rows_per_fragment = 1000000);
```

`OptimizeExec` asks Lance to plan compaction and parallelizes the resulting
`CompactionTask` objects with one Spark partition per task. Each executor
opens the table, executes its native task and returns a `RewriteResult`.
The driver collects the results and calls `Compaction.commitCompaction`
with the resolved options. A plan with no work returns four zero counts.
The command reports fragments and files added and removed. [SQL reference](../../docs/src/operations/ddl/optimize.md) · [Planning, execution and commit](../../lance-spark-base_2.12/src/main/scala/org/apache/spark/sql/execution/datasources/v2/OptimizeExec.scala)

Lance considers index coverage when grouping fragments. Two adjacent
fragments covered by different segment sets can be ineligible for the
same compaction task. Compaction also changes physical addresses. For
example, a zonemap or Bloom filter can lose coverage when its fragment
is rewritten. Inspect the result and refresh the affected index if needed.
[Compaction and index coverage](../../docs/src/operations/ddl/refresh-index.md#notes-and-limitations)

## Column backfills

To populate a new column from an existing table, carry the target's physical
address and fragment ID through the source view. This example adds the
length of each user's name to the table.

```sql
CREATE TEMPORARY VIEW name_features AS
SELECT _fragid, _rowaddr, length(name) AS name_length FROM lance.db.users;

ALTER TABLE lance.db.users ADD COLUMNS name_length FROM name_features;
```

The backfill writes request a Spark distribution clustered by `_fragid`.
`AbstractBackfillWriter` buffers the projected values and `_rowaddr` in
Arrow vectors per fragment until task commit. A task assigned several large
fragments can hold their buffers at once. `ADD COLUMNS … FROM` uses
`fragment.mergeColumns` with the row address as the join key, then returns
the updated fragment metadata and merged schema. The driver commits a Lance
`Merge` against its write version. [Backfill writer](../../lance-spark-base_2.12/src/main/java/org/lance/spark/write/AbstractBackfillWriter.java) · [Add-columns commit](../../lance-spark-base_2.12/src/main/java/org/lance/spark/write/AddColumnsBackfillBatchWrite.java)

`UPDATE COLUMNS … FROM` updates existing columns at matching addresses.
It preserves target type and encoding metadata and keeps the existing
addresses. The driver includes the matched physical offsets and modified
field IDs in a Lance `Update` with `RewriteColumns` mode. With stable row
IDs, the offsets identify which rows need their last-updated version
advanced. A source view built from physical addresses should correspond to
the target snapshot, particularly across compaction. [Update-columns examples](../../docs/src/operations/dml/update-columns.md) · [Update commit](../../lance-spark-base_2.12/src/main/java/org/lance/spark/write/UpdateColumnsBackfillBatchWrite.java)

## Deletes and retention

In Spark 3.5's position-delta write, a task records deleted physical offsets
by fragment. Updates can also emit replacement rows in new fragments. Lance
publishes the deletion metadata and surviving or replacement fragments in a
new version. A read of an older retained version can still see the earlier
rows. [Position-delta writer](../../lance-spark-3.5_2.12/src/main/java/org/lance/spark/write/SparkPositionDeltaWrite.java) · [Delete syntax](../../docs/src/operations/dml/delete.md)

`VACUUM` runs Lance's cleanup policy on the driver. Its version/timestamp
boundary and tag options govern retention. Plan a long-running read or
index build against a version that will remain accessible for all tasks
and retries. [Vacuum options and results](../../docs/src/operations/ddl/vacuum.md) · [Cleanup execution](../../lance-spark-base_2.12/src/main/scala/org/apache/spark/sql/execution/datasources/v2/VacuumExec.scala)
