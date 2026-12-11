# Distributed scan and index development plan

This proposal starts from Lance Spark `b491c1f` and Lance Java 14.0.3.
Spark already pins fragment scans, builds scalar index segments on
executors, and distributes vector queries over existing segments. The
proposed changes address skew within a fragment, recovery of long index
builds, and parallel maintenance of a named index. [Current Spark execution](docs/00-overview.md) · [Lance reference plan](https://github.com/geserdugarov/lance-open-source/blob/4c14b233541de4ec8b31ea11e05e070bb85c2329/plans/distributed-mode.md) · [Companion Ray plan](https://github.com/geserdugarov/lance-ray-open-source/blob/12f68ffa377686c0ed6b2651ded356a406ca05c6/plans/distributed-mode.md)

## Plan and execute size-bounded scans

`LanceSplit.planScan` currently produces one split per fragment. A large
fragment can leave one task running after its peers finish. Small fragments
can each incur the cost of a Spark task and dataset open. Give an ordinary
projected scan an optional target in physical rows or estimated bytes and
retain the whole-fragment path as the default. [Current split planner](../lance-spark-base_2.12/src/main/java/org/lance/spark/read/LanceSplit.java)

**Driver planning.** Resolve the same table, version, filter and projection
that the executors will use. Apply conservative fragment pruning first.
The pinned Java binding can scan a list of physical `FragmentSlice` values.
For a row-bounded prototype, derive offsets from verified physical row
counts. The logical counts cached for limit pruning exclude deletions, so
using them as end offsets can skip live rows. For byte targets, expose
Lance's `Scanner::plan_splits` through a supported Java binding. The
reference Rust implementation prorates the sizes of base files containing
projected or filter fields. Its byte target is an estimate and a single
row can exceed it.
[Java fragment metadata](https://github.com/lance-format/lance/blob/v14.0.3/java/src/main/java/org/lance/FragmentMetadata.java) · [Native split planner](https://github.com/lance-format/lance/blob/0be7b72ad752432249a87435eb88509fc9c62a99/rust/lance/src/dataset/scanner/split.rs)

For example, consider unsharded fragments 7, 9 and 11 with 9, 2 and 1
physical rows. A target of four allows the following assignment.

| Spark input partition | Slices as `(fragment ID, row offset, row count)` |
| --- | --- |
| 0 | `(7, 0, 4)` |
| 1 | `(7, 4, 4)` |
| 2 | `(7, 8, 1)`, `(9, 0, 2)`, `(11, 0, 1)` |

If offsets 2 and 5 in fragment 7 were deleted, the three unfiltered scans
return 3, 3 and 4 live rows. Executor retries must reopen the same version
for those offsets to keep their meaning.

**Executor reads.** Carry the slices in `LanceInputPartition` alongside the
pinned read options, namespace context and projection. The existing per-fragment
reader calls `fragment.newScan` and can supply a constant `_fragid`. A reader
that combines fragments must derive `_fragid` for each output row or process
each fragment's slices separately. This Java example shows the native part
for a path-based dataset with `id` and `score` columns. It counts matching
rows in the supplied split. A Spark reader would yield the batches.

```java
static long countMatchingRows(LanceSparkReadOptions pinned, List<FragmentSlice> slices)
    throws Exception {
  ScanOptions options = new ScanOptions.Builder()
      .columns(Arrays.asList("id", "score"))
      .filter("score >= 0.9")
      .fragmentSlices(slices)
      .build();
  try (Dataset dataset = Utils.openDatasetBuilder(pinned).build();
       LanceScanner scanner = dataset.newScan(options);
       ArrowReader batches = scanner.scanBatches()) {
    long rows = 0;
    while (batches.loadNextBatch()) {
      rows += batches.getVectorSchemaRoot().getRowCount();
    }
    return rows;
  }
}
```

**Eligibility.** Start with plain reads on V2 storage and deterministic
predicates. Keep existing execution for legacy files, nearest/FTS, pushed
aggregates, offset, limit or ordered top-k until a correct whole-query plan
exists. Leave residual Spark filters above the scan. Admit runtime pruning
only when it can discard slices without changing those semantics. Preserve
any partitioning promised to fragment-aware or key-grouped joins. For
example, packing different sharding keys into a partition invalidates its
advertised key. [Java slice semantics and tests](https://github.com/lance-format/lance/blob/v14.0.3/java/src/test/java/org/lance/ipc/LanceScannerFragmentSliceTest.java) · [Spark pruning and partitioning](../lance-spark-base_2.12/src/main/java/org/lance/spark/read/LanceScan.java)

**Acceptance.** Compare the multiset of row IDs, physical addresses, fragment
IDs and projected values with the ordinary scan at one retained version.
Use one oversized fragment, several small appends, a deletion in the middle,
stable IDs, a partially covering scalar index and an empty result. Repeat
after an append between planning and execution. Record planning time, task
count, bytes read and the slowest task at fixed executor resources. Where
native scan counters expose scalar index evaluations, sum them across tasks
to detect repeated index work as the number of splits grows.

## Recover and publish an index build

Use the existing pinned scalar build and its single driver publication as
the starting point. For a first SQL vector build, use IVF_FLAT and shared
centroids. Extend to IVF_PQ once a shared codebook also survives retries and
driver restart. Index coverage is expressed in whole fragments even when a
read task can use a smaller physical slice. [Vector build protocol](docs/05-distributed-vector-index-creation.md)

1. **Record and retain the input.** Create a durable job record with the
   table and target ref, source version, field ID and dimension, index name,
   family, metric, training parameters and intended fragment groups. Start
   on the writable main table, consistent with current index DDL. Keep the
   snapshot accessible with a job-owned tag or an equivalent retention
   guarantee. Persist the trained model and its digest, then broadcast or
   load that exact model on executors. A restarted application must verify
   the original table and snapshot identity before reusing work.
2. **Select one result per assignment.** Give each Spark task attempt a
   distinct segment UUID. Record its assignment, model identity and native
   segment metadata durably. Task retries and speculative execution can
   finish for the same group. Select one successful attempt for each group.
   Check for distinct UUIDs, matching field and model, disjoint incoming
   coverage and exact union with the planned groups. Keep the old logical
   index visible while the replacement is being built.
3. **Publish once.** Persist the chosen UUIDs and publication intent before
   calling `commitExistingIndexSegments` from one publisher. A concurrent
   append can stay uncovered. If a rewrite retires an assigned fragment,
   replan its replacement or surface the coverage loss before proceeding.
   Record the committed version and verify the effective coverage there, including
   any surviving old segments after partial replacement. On loss of the
   acknowledgement, reconcile the selected UUIDs with retained manifest
   history, including intervening commits. An inconclusive history leaves
   the job pending reconciliation. Release retention and clean up losing
   attempts only when committed references and job ownership are known.
4. **Exercise recovery.** Fail a task after writing files, finish two attempts
   for one group, restart the driver, and lose a commit response followed
   by another table commit. Verify one logical publication and its coverage.
   Repeat with a concurrent append, a rewrite and a dropped or replaced
   index. Compare scalar results with a scan at the committed version.
   For vectors, inspect eligible rows as well as fragment coverage where
   the native API exposes coverage gaps. Check recall against an exact
   query at that version. [Current scalar publication](../lance-spark-base_2.12/src/main/scala/org/apache/spark/sql/execution/datasources/v2/AddIndexExec.scala) · [Current refresh races](../docs/src/operations/ddl/refresh-index.md#notes-and-limitations)

## Search and index maintenance

- **Search coverage.** Keep one owner per live segment and retain exact
  fallback for an uncovered append. Also test a vector updated inside a
  covered fragment. The newer Lance retrieval resolver identifies stale
  row addresses from overlays. If the binding cannot express the required
  scope, use a whole-snapshot native query for that case. Match metric,
  prefilter and refinement semantics before applying Spark's global
  `(_distance, _rowid)` ordering and pagination. [Spark search planner](../lance-spark-base_2.12/src/main/java/org/lance/spark/search/LanceDistributedSearchScan.java) · [Native retrieval scope](https://github.com/lance-format/lance/blob/0be7b72ad752432249a87435eb88509fc9c62a99/rust/lance/src/dataset/retrieval/snapshot.rs)
- **Payload size.** Today the worker projection includes the requested
  payload columns. For wide rows, measure moving only `_rowid` and
  `_distance` through the global top-k and fetching the winners from the
  pinned version in rank order. Check Java `Dataset.takeRows` with stable
  IDs, missing IDs, ties and multiple batches before relying on its lookup
  semantics. Compare returned payloads and candidate bytes with the current
  reader. [Pinned Java dataset](https://github.com/lance-format/lance/blob/v14.0.3/java/src/main/java/org/lance/Dataset.java)
- **Named index optimization.** Today the driver calls `Dataset.optimizeIndices`.
  The reference Java API uses `OptimizeIndices.plan` to produce serializable
  build tasks and merge groups. Once that API is available in the connector
  dependency, run the build tasks on executors, feed each merge its group's
  selected results, and call `OptimizeIndices.commit` with the merged
  results and original options. For bounded consolidation,
  omit a required group and verify that incomplete surviving coverage is
  rejected. Preserve the existing SQL result counts and compare queries
  before and after maintenance on the same input data. [Current SQL command](../docs/src/operations/ddl/optimize-index.md) · [Reference Java optimizer tests](https://github.com/lance-format/lance/blob/0be7b72ad752432249a87435eb88509fc9c62a99/java/src/test/java/org/lance/index/optimize/OptimizeIndicesTest.java)

Benchmark one, two and four executor slots on the same snapshot with a fixed
query set and segment count. Record build throughput, p95 search latency,
candidate bytes and peak driver and executor memory. Vary segment count
separately to measure query fan-out.
