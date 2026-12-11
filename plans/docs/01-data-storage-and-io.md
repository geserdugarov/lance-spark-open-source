# Data storage and I/O

## Planning a scan

Consider a table with ten fragments. A projection of two columns can still
produce ten Spark input partitions. A zonemap that rules out seven fragments
can reduce the plan to three. Changing the scanner's batch size changes how
those tasks stream rows. The driver makes its partition and pruning decisions
before the executor creates an Arrow reader. [SQL scan example](../../docs/src/operations/dql/select.md#reading-a-projected-snapshot)

1. `LanceScanBuilder` accepts a required schema and supported Spark predicates.
   It keeps track of residual predicates so that pushing a limit cannot discard
   rows Spark still needs to test. For a table scan, it opens a dataset and
   reads its schema, manifest summary and applicable fragment statistics.
2. `LanceSplit.planScan` enumerates the manifest on that handle. It records
   one whole fragment per split, each fragment's logical row count after
   deletions and the resolved `LanceRef`. A tag or moving branch head is
   resolved to the opened numeric version with its branch identity.
3. `LanceScan.planInputPartitions` applies eligible row-address, zonemap,
   sharding and runtime filters. Fragments outside known zonemap coverage
   remain candidates. A plain pushed limit can use manifest row counts to
   stop scheduling fragments early when no predicate or ordering requires
   the others. Spark retains the global limit for a partial pushdown.
4. On an executor, `LanceFragmentScanner` opens that version through
   `Utils.openDatasetBuilder`, finds the fragment and calls `fragment.newScan`
   with the projected columns, compiled predicate and batch size. Spark
   evaluates residuals and combines partition results according to its plan.

[Scan builder](../../lance-spark-base_2.12/src/main/java/org/lance/spark/read/LanceScanBuilder.java) · [Split and version capture](../../lance-spark-base_2.12/src/main/java/org/lance/spark/read/LanceSplit.java) · [Partition pruning](../../lance-spark-base_2.12/src/main/java/org/lance/spark/read/LanceScan.java) · [Executor scan](../../lance-spark-base_2.12/src/main/java/org/lance/spark/internal/LanceFragmentScanner.java)

Some queries bypass the ordinary partition scan. An unfiltered `COUNT(*)`
can be answered from metadata. Certain fully indexed predicates can use
`LanceIndexedCountScan`, and other supported counts return partials for Spark
to sum. An empty set of surviving fragments must still yield a count of zero.
An offset that Spark has fully pushed prevents a later runtime filter from
moving ahead of it. [Aggregate handling](../../lance-spark-base_2.12/src/main/java/org/lance/spark/read/LanceScanBuilder.java) · [Count pushdown tests](../../lance-spark-base_2.12/src/test/java/org/lance/spark/read/BaseSparkConnectorAggPushdownTest.java)

## Row identity and Arrow batches

| Field | Meaning on a scan |
| --- | --- |
| `_rowaddr` | Physical address in the selected version. The upper 32 bits identify the fragment and the lower 32 bits identify the physical row offset. |
| `_fragid` | ID of the containing fragment, used for routing joins and column backfills. |
| `_rowid` | Lance row identity. On a table with stable row IDs it can follow a row through compaction. Only on tables without stable IDs can Spark derive the fragment from this value as it does for a row address. |

The default columnar reader adapts native Arrow vectors to Spark's
`ColumnarBatch`. The optional Arrow batch path imports a C Data stream into
an allocator under Spark's root and supplies Spark-compatible Arrow vectors
for supported schemas. Some projected fields, such as a blob descriptor or
requested row metadata, require additional scanner columns or derived
vectors. Preserve those fields when pruning the user projection.
[Columnar scanner](../../lance-spark-base_2.12/src/main/java/org/lance/spark/internal/LanceFragmentColumnarBatchScanner.java) · [Read examples and metadata columns](../../docs/src/operations/dql/select.md)

## Publishing a batch write

For an insert into an existing table, the connector resolves a write version
and schema before tasks start. `LanceDataWriter` converts Spark rows to Arrow
and feeds a native fragment writer. The task waits for fragment creation and
returns a `LanceBatchWrite.TaskCommit` with fragment metadata. A single Spark
partition can produce multiple fragments. Uncommitted files become table
data when the driver publishes their metadata.
[Task writer](../../lance-spark-base_2.12/src/main/java/org/lance/spark/write/LanceDataWriter.java)

`LanceBatchWrite.commit` collects the messages, constructs a Lance
`Append` or `Overwrite` and supplies the transaction's read version.
An empty append is a no-op. An empty overwrite can truncate the table.
With a staged create or replace, the batch write hands the fragments,
schema and write settings to `StagedCommit`. The catalog's
`commitStagedChanges` then publishes them. A failure before publication
can leave unreferenced files. A successful task message alone does not
identify a committed version. [Batch commit](../../lance-spark-base_2.12/src/main/java/org/lance/spark/write/LanceBatchWrite.java) · [Staged commit](../../lance-spark-base_2.12/src/main/java/org/lance/spark/write/StagedCommit.java)

## Namespace and storage access

A namespace table carries its catalog and table identity along with storage
options. `Utils.OpenDatasetBuilder` combines the operation's options with
initial options returned for the table and attaches a managed native
session. Executor paths that need credential vending establish the namespace
context there. A driver-local filesystem path used in a multi-host job must
refer to the same data on the executors. SQL time travel also determines
which schema Spark analyzes. [Dataset opens](../../lance-spark-base_2.12/src/main/java/org/lance/spark/utils/Utils.java) · [Executor namespace](../../lance-spark-base_2.12/src/main/java/org/lance/spark/internal/ExecutorNamespace.java) · [Time travel](../../docs/src/operations/dql/select.md#time-travel)
