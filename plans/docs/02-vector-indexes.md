# Building and querying indexes

## Building a scalar index

The Spark SQL extension accepts one indexed column. Supported methods at this
revision are `btree`, `bitmap`, `label_list`, `zonemap`, `bloomfilter`,
`ngram`, `rtree` and `fts` (also named `inverted`). The connector resolves
the field against the Lance schema, so an index on a nested field is tied
to its field ID and canonical path. Method parameters such as tokenizer
settings go to Lance. Spark consumes `num_segments`, `train` and the BTree
build-mode settings during planning. [SQL reference](../../docs/src/operations/ddl/create-index.md) · [Method dispatch](../../lance-spark-base_2.12/src/main/scala/org/apache/spark/sql/execution/datasources/v2/AddIndexExec.scala)

This example builds and inspects a BTree over an existing users table.

```sql
ALTER TABLE lance.db.users CREATE INDEX user_id_idx
USING btree (id) WITH (num_segments = 2);
SHOW INDEXES FROM lance.db.users;
```

In fragment mode, the driver takes live row counts and fragment IDs from one
manifest. It groups adjacent IDs in sorted order, minimizing the largest
group's row count for the selected number of segments. The default count
is the smaller of fragment count and Spark's default parallelism. Each
nonempty group gets one RDD partition. Spark's available task slots determine
how many groups run at once. Contiguous coverage also leaves adjacent
fragments within a segment eligible for compaction. [Assignment and compaction tests](../../lance-spark-base_2.12/src/test/java/org/lance/spark/update/BaseAddIndexTest.java)

Each executor reopens the pinned version, sets `withFragmentIds` on
`IndexOptions` and returns the encoded `Index` from `dataset.createIndex`.
The driver opens the live table and calls `commitExistingIndexSegments`.
Lance can publish multiple physical segments under a single name in that
transaction. The result count intersects the new segments' committed coverage
with live fragments. If every declared fragment was retired before the
precommit check, the command fails. A partial retirement can yield a smaller
count. [Build and publication](../../lance-spark-base_2.12/src/main/scala/org/apache/spark/sql/execution/datasources/v2/AddIndexExec.scala)

BTree `build_mode = 'range'` reads the pinned table through Spark, partitions
by fragment ID, and sorts by indexed value within each partition. Each
nonempty partition feeds Lance presorted values and physical row addresses.
The driver publishes those segments through the same commit API. With
`train = false`, or with an empty table, the driver registers an empty
index and skips the segment tasks. [Deferred and incremental maintenance](03-maintenance-and-data-evolution.md#refreshing-and-optimizing-an-index)

## Vector search

`VECTOR_SEARCH` resolves a catalog table and uses one namespace
`queryTable` request by default. With
`spark.sql.lance.search.distributed.enabled=true`, the Spark driver resolves
the vector field, inspects native index descriptions and fragment coverage,
and pins the opened dataset version into the partition plan.
[SQL usage](../../docs/src/operations/dql/vector-search.md) · [Partition planner](../../lance-spark-base_2.12/src/main/java/org/lance/spark/search/LanceDistributedSearchScan.java)

| Work on an executor | Native query |
| --- | --- |
| One segment with live coverage | Restrict `ScanOptions.indexSegments` to its UUID and run nearest-neighbor search. |
| One uncovered fragment | Restrict `ScanOptions.fragmentIds` to its ID and use exact KNN with `setUseIndex(false)`. |
| Indexed-only query | `fast_search` omits uncovered fragments. An empty set of eligible units can produce zero rows. |
| Exact baseline | `bypass_vector_index` sends every live fragment down the flat path. |

For example, two live segments and one uncovered append produce three tasks
on the ordinary mixed path. Each returns up to `k + offset` candidates.
Both paths need the same distance metric. For a mixed plan the connector
uses the index metric when the query omits it and requests refinement with
factor 1 on indexed tasks when the caller supplied no factor. That rescores
their candidates against the original vectors. Recall still depends on which
neighbors the approximate search retrieved. [Worker scan options](../../lance-spark-base_2.12/src/main/java/org/lance/spark/search/LanceDistributedSearchColumnarPartitionReader.java)

Spark merges by ascending `(_distance, _rowid)`, applies the offset and
limit globally, and projects away the internal row ID unless requested. A
filtered distributed query requires `prefilter => true`. The namespace path
also serves postfiltered queries and distance bounds. The index-backed
tests construct real IVF segments through Java, append uncovered data,
and exercise metrics, quantization, ties, offsets and snapshot pinning.
[Merge plan](../../lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LanceSearchTableFunctions.scala) · [Index-backed tests](../../lance-spark-base_2.12/src/test/java/org/lance/spark/search/BaseSparkDistributedVectorSearchIndexTest.java) · [Paging tests](../../lance-spark-base_2.12/src/test/java/org/lance/spark/search/BaseSparkDistributedVectorSearchTest.java)

## Full-text and hybrid search

`SEARCH` produces a full-text scan with a Spark score ordering and limit.
A query-capable namespace can serve it in one input partition when the
distributed flag is off, the read does not target a branch or tag, and
there is no pushed aggregation. The local path scans matching rows per
fragment and lets Spark select the global top scores. Each fragment scan
can consult multiple index segments to score its matches. Partial index
coverage can affect BM25 scores as well as query cost. [Full-text execution](../../docs/src/operations/dql/search.md#execution) · [Index coverage and scores](../../docs/src/operations/dql/fts.md#index-coverage-affects-relevance-scores)

`HYBRID_SEARCH` uses one Spark partition. Its reader sends vector and
full-text requests to the namespace and combines the candidate lists by
reciprocal rank fusion. The distributed-search flag applies to standalone
vector and full-text search. [Hybrid execution](../../docs/src/operations/dql/hybrid-search.md#execution)
