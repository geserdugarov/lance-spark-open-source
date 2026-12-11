# Versions and compatibility

## What a version identifies

| Version at connector revision `b491c1f` | What it selects |
| --- | --- |
| `org.lance:lance-spark-bundle-3.5_2.12:0.9.1-beta.2` | A connector release, Spark compatibility line and Scala binary version. |
| `org.lance:lance-core:14.0.3` | The Java APIs and native Lance implementation available to this build. The parent POM also pins the Lance namespace API to `0.12.0` and the implementation version used by tests to `0.4.2`. |
| `VERSION AS OF 5` on a table | Version 5 of that table's manifest. A branch-qualified snapshot includes the branch identity. |
| `file_format_version`, for example `2.2` | The encoding used for Lance data files. A manifest records the dataset's default, and individual files can carry different versions. |

[Dependency pins](../../pom.xml) · [Package selection](../../docs/src/install.md) · [Time travel](../../docs/src/operations/dql/select.md#time-travel) · [File format resolution](../../lance-spark-base_2.12/src/main/java/org/lance/spark/utils/FileFormatVersionResolver.java)

## Spark and Scala build matrix

These are the compile-time dependency versions in the parent and module
POMs at the source revision. The bundle name uses the Spark major/minor
line and Scala binary version. Docker integration jobs can use a different
Spark patch within that line. [Parent POM](../../pom.xml) · [Docker runtime versions](../../docker/versions.mk) · [CI matrix](../../.github/workflows/spark.yml)

| Spark dependency | Scala binary versions | Arrow Java version selected by the connector module |
| --- | --- | --- |
| 3.4.4 | 2.12, 2.13 | 14.0.2 |
| 3.5.5 | 2.12, 2.13 | 15.0.2 |
| 4.0.0 | 2.13 | 18.1.0 |
| 4.1.1 | 2.13 | 18.3.0 |
| 4.2.0 | 2.13 | 19.0.0 |

The Scala compiler pins are 2.12.20 and 2.13.16. CI runs Maven on JDK 17.
Shared connector sources and tests live under `lance-spark-base_2.12`.
The module POMs add source roots from the appropriate Spark version and
select the base artifact for the Scala binary version. A parser fix in the
3.5 source tree can also affect a module that reuses it. Spark 3.4 needs
the positional `VECTOR_SEARCH` call. Named SQL function arguments are
available from Spark 3.5. [3.5 / 2.13 source roots](../../lance-spark-3.5_2.13/pom.xml) · [4.2 source roots](../../lance-spark-4.2_2.13/pom.xml) · [Search call forms](../../docs/src/operations/dql/vector-search.md)

Two compatibility checks belong at this boundary. A Catalyst case-class
method can have a different JVM descriptor on another distribution of the
same Spark line. Use the existing node-update methods and runtime-aware
factories. For columnar reads, transferring a C stream across the native
boundary lets the receiving side construct vectors with its own Arrow
classes. Exercise the normal columnar path and any opt-in Arrow path a
change touches. [Catalyst compatibility helpers](../../lance-spark-base_2.12/src/main/scala/org/apache/spark/sql/catalyst/CatalystCompat.scala) · [Columnar batch scanner](../../lance-spark-base_2.12/src/main/java/org/lance/spark/internal/LanceFragmentColumnarBatchScanner.java)

## Which distributed APIs reach Spark

| Capability | Lance Java 14.0.3 | Spark connector at this revision |
| --- | --- | --- |
| Scan a physical fragment slice | `FragmentSlice(fragmentId, rowOffset, rowCount)` and `ScanOptions.Builder.fragmentSlices` | Ordinary scans plan whole fragments. The Java scanner at this pin has no size-bounded split planner. |
| Build and publish index segments | `Dataset.createIndex` with fragment IDs returns an uncommitted segment. `commitExistingIndexSegments` publishes a list. | Used for scalar builds. Java also has IVF/PQ training and vector segment tests. The SQL method table contains scalar methods. |
| Search a vector segment | `ScanOptions.Builder.indexSegments` accepts UUIDs. | Used by distributed `VECTOR_SEARCH` alongside exact scans of uncovered fragments. |
| Maintain indexes | `Dataset.optimizeIndices(OptimizeOptions)` | Driver-side named index maintenance. The separate table compaction APIs already provide plan, task and commit stages. |

The newer Lance reference used in the companion design has a Rust
`Scanner::plan_splits` and a Java `OptimizeIndices` plan/execute/merge/commit
API. When porting either, check the Java artifact actually bundled on the
driver and executors. [Pinned Java scanner options](https://github.com/lance-format/lance/blob/v14.0.3/java/src/main/java/org/lance/ipc/ScanOptions.java) · [Pinned Java dataset](https://github.com/lance-format/lance/blob/v14.0.3/java/src/main/java/org/lance/Dataset.java) · [Reference split planner](https://github.com/lance-format/lance/blob/0be7b72ad752432249a87435eb88509fc9c62a99/rust/lance/src/dataset/scanner/split.rs) · [Reference Java optimizer](https://github.com/lance-format/lance/blob/0be7b72ad752432249a87435eb88509fc9c62a99/java/src/main/java/org/lance/index/optimize/OptimizeIndices.java)

## Reading existing datasets

SQL `VERSION AS OF` resolves the historical schema during analysis. A
DataFrame `version` read option applies after Spark has analyzed the current
schema, so the projected fields must be compatible with the selected
version. An index segment has its own field IDs, build version and coverage.
For example, BTree segments built before Lance 14 on a stable-row-ID table
can remain readable, while an incremental refresh that mixes identifier
domains is rejected. Rebuilding the named index establishes a consistent
set of segments. [Historical schema behavior](../../docs/src/operations/dql/select.md#query-by-version) · [BTree refresh compatibility](../../docs/src/operations/ddl/refresh-index.md#notes-and-limitations)

A connector upgrade can also encounter multiple file encodings in one
dataset. For example, promoting a blob field can require 2.2 data files
while the manifest still has an older default. The write and compaction
paths resolve a compatible output format. For changes to this logic,
exercise an existing dataset and read it again after an append or rewrite.
[Blob configuration](../../docs/src/config.md#blob-v2-writes) · [Legacy blob test fixture](../../lance-spark-base_2.12/src/test/resources/blob_v1_in_22_files/README.md)
