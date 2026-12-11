# Distributed execution in Lance Spark

Spark plans SQL and DataFrame operations and schedules their tasks. The
connector translates those plans into Lance Java calls. Lance reads and
writes Arrow data through JNI and publishes dataset versions. The following
paths describe connector `0.9.1-beta.2` at `b491c1f`, built with
`org.lance:lance-core:14.0.3`. [Source revision](https://github.com/lance-format/lance-spark/tree/b491c1f23957d59313574f9496318d1282dd05ff) · [Compatibility and build matrix](04-versions-and-compatibility.md)

| Spark operation | Unit of work | Where the result comes together |
| --- | --- | --- |
| Projected table scan | One surviving Lance fragment per Spark input partition | Each task streams batches from the planned version. Spark evaluates residual operators. [Read planning](01-data-storage-and-io.md#planning-a-scan) |
| `INSERT INTO` / `INSERT OVERWRITE` | A writer task produces fragment files | The driver collects fragment metadata and commits an append or overwrite. [Batch writes](01-data-storage-and-io.md#publishing-a-batch-write) |
| `ALTER TABLE … CREATE INDEX` / `REFRESH INDEX` | Groups of whole fragments for scalar segment builds | The driver publishes the segments in one Lance transaction. [Scalar indexes](02-vector-indexes.md#building-a-scalar-index) |
| `VECTOR_SEARCH` | One namespace request by default. In distributed mode, one Spark task per live index segment and one per uncovered fragment. | The namespace ranks a single request. On the distributed path Spark merges the task candidates. [Vector search](02-vector-indexes.md#vector-search) |
| `SEARCH` / `HYBRID_SEARCH` | Full-text search uses a namespace request or per-fragment scans. Hybrid search issues both requests from one task. | Spark applies the full-text ordering and limit. The hybrid reader fuses the two rankings. [Full-text and hybrid search](02-vector-indexes.md#full-text-and-hybrid-search) |
| `OPTIMIZE` / `ALTER TABLE … OPTIMIZE INDEX` | Data compaction runs native rewrite tasks on executors. Named index optimization runs on the driver. | Lance commits the rewrite results or maintains the named index. [Maintenance](03-maintenance-and-data-evolution.md) |
| `ALTER TABLE … ADD/UPDATE COLUMNS … FROM` | Spark clusters source rows by fragment ID | Tasks return updated fragment metadata for a versioned driver commit. [Column backfills](03-maintenance-and-data-evolution.md#column-backfills) |

Spark SQL currently builds scalar indexes. It can search vector indexes
created by other Lance clients. The pinned Java binding also provides a
fragment-based vector build protocol. [Distributed vector index creation](05-distributed-vector-index-creation.md)

The proposed scan changes assign physical row ranges to Spark tasks. The
index build plan retains a source version and tracks successful segment
attempts through publication. [Distributed execution plan](../distributed-mode.md)

## Following a query

Start at `LanceDataset.newScanBuilder` for a DataSource V2 scan, or
`LanceSearchTableFunctions` for a search table function. For an extension
command, follow the parsed logical plan into `LanceDataSourceV2Strategy`
and its physical command. These entry points determine what executes on the
driver, which inputs cross the Spark task boundary and who owns publication.
[Table implementation](../../lance-spark-base_2.12/src/main/java/org/lance/spark/LanceDataset.java) · [Search functions](../../lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LanceSearchTableFunctions.scala) · [Physical planning strategy](../../lance-spark-base_2.12/src/main/scala/org/apache/spark/sql/execution/datasources/v2/LanceDataSourceV2Strategy.scala)
