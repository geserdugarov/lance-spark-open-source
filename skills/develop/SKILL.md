---
name: develop
description: Implement and validate Lance Spark connector changes to DataSource V2 reads and writes, SQL extensions, indexing, compatibility modules, and their documentation.
---

# Develop Lance Spark

Start with the public Spark SQL or DataFrame operation and follow it into the
shared module. Version modules compile shared sources and supply the Spark
entry points and concrete test suites. Their POMs identify the source
directories used by each build. [Repository conventions](../../AGENTS.md) · [Contributor setup](../../CONTRIBUTING.md)

## Find the implementation and a test

| Change | Entry points | Tests to start with |
| --- | --- | --- |
| Reads and predicate pushdown | `LanceDataset.newScanBuilder`, `LanceScanBuilder`, `LanceScan`, `LanceSplit` | `BaseSparkConnectorReadTest`, `BaseLanceRuntimeFilteringIntegrationTest` |
| Vector or full-text search | `LanceSearchTableFunctions`, `LanceDistributedSearchScan`, `LanceScanBuilder.shouldNamespaceFtsScan` | `BaseSparkDistributedVectorSearchTest`, `BaseSparkDistributedFullTextSearchTest` |
| Writes, storage options and commits | `SparkWrite`, `LanceDataWriter`, `LanceBatchWrite`, `StagedCommit` | `BaseSparkConnectorWriteTest`, `StagedCommitTest` |
| Index DDL and maintenance | `AddIndexExec.scala` includes `IndexUtils` and the segment jobs. See also `RefreshIndexExec`, `OptimizeIndexExec` and `OptimizeExec`. | `BaseAddIndexTest`, `BaseRefreshIndexTest`, `BaseOptimizeTest` |
| New SQL syntax | `LanceSqlExtensions.g4`, the affected version's parser/AST builder, logical plan and `LanceDataSourceV2Strategy` | `LanceSqlExtensionsAstBuilderTest` and the command's execution suite |

## Preserve the Spark and Lance contracts

- For a new read option, follow its value from the table or DataFrame through
  `LanceSparkReadOptions`, driver planning and executor `ScanOptions`.
  Reopen datasets with `Utils.openDatasetBuilder`. Preserve the pinned
  `LanceRef`, namespace identity, initial storage options and executor
  credential-vending path where the operation uses them.
- Put shared behavior in `lance-spark-base_2.12/src/main`. Use Scala for new
  code unless the Spark interface requires Java. For a Catalyst rewrite use
  `withNewChildren`, `withNewQuery`, `withNewTable` or `node.withArg(_.field)(value)`
  from `CatalystCompat`.
  A case-class `copy` compiled against one Spark distribution can fail to
  link on another.
- Keep Arrow and JNI handles on the process that owns them. Ship serializable
  assignments and return fragment or segment metadata to the driver. When
  changing a writer, follow both task completion and abort through resource
  cleanup and check which driver operation makes the output visible.
- Compare scan results at the same dataset version, including duplicate
  values and deletions. For a search change, include an indexed fragment and
  an uncovered append. For an index change, check the query and the committed
  fragment coverage as well as the command's output row.

## Validate the affected surface

Run a focused Spark 3.5 / Scala 2.13 suite from the repository root.

```sh
./mvnw test -pl lance-spark-3.5_2.13 -am -Dtest=AddIndexTest -Dsurefire.failIfNoSpecifiedTests=false
```

Choose the concrete suite in the version module. Check the Surefire summary
for tests actually run. For changes to Spark internals, also exercise the
affected Spark lines. New functionality needs an integration test on a real
dataset. These commands exercise the local PySpark backend and check style.

```sh
make integration-test SPARK_VERSION=3.5 SCALA_VERSION=2.12 TEST_BACKENDS=local
make lint
```

Document configuration in `docs/src/config.md`, SQL operations under
`docs/src/operations/` and version support in `docs/src/install.md`. Build
the guide from the repository root with
`uv run --no-project --with-requirements docs/requirements.txt mkdocs build --strict -f docs/mkdocs.yml`.
