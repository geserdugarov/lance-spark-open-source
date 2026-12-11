# Distributed vector index creation

Spark already has two pieces of a distributed vector build. Its SQL scalar
builder schedules groups of fragments and publishes native segment metadata.
Its distributed vector search reads independently built segments. In between,
Lance Java 14.0.3 can train a shared model and build vector segments over
specified fragments. The Spark SQL `CREATE INDEX` dispatcher currently
accepts scalar methods only. This page traces the tested Java protocol and
where a future Spark command could use it. [Scalar builder](../../lance-spark-base_2.12/src/main/scala/org/apache/spark/sql/execution/datasources/v2/AddIndexExec.scala) · [Spark search fixture](../../lance-spark-base_2.12/src/test/java/org/lance/spark/search/BaseSparkDistributedVectorSearchIndexTest.java) · [Lance Java vector tests](https://github.com/lance-format/lance/blob/v14.0.3/java/src/test/java/org/lance/index/VectorIndexTest.java)

## What runs today

The Spark test `BaseSparkDistributedVectorSearchIndexTest` writes several
fragments, constructs real vector segments with Lance Java and queries them
through Spark. Its build helper runs in the test process. The distributed
Spark job in this fixture is the search. The pinned Java tests exercise
multi-segment publication for IVF_FLAT, IVF_PQ and IVF_SQ.

| Stage | Native call or data | Why the boundary matters |
| --- | --- | --- |
| Train IVF | `VectorTrainer.trainIvfCentroids` produces a centroid array. Set it with `IvfBuildParams.Builder.setCentroids`. | Every group can assign vectors to the same IVF partitions. Pass the intended metric when training. |
| Train PQ for IVF_PQ | `VectorTrainer.trainPqCodebook` produces a codebook. Set it with `PQBuildParams.Builder.setCodebook`. | Builders need matching dimension, subvector count, bit width, metric and codebook. |
| Build a group | Construct `VectorIndexParams`, set `withFragmentIds` on the `IndexOptions` builder, and pass the built options to `Dataset.createIndex`. | The return value describes an uncommitted segment, with UUID and fragment coverage. Readers can use it once a manifest references it. |
| Publish | Call `dataset.commitExistingIndexSegments(name, column, segments)`. | One logical name can refer to several segments in the new version. A separate physical merge is optional. |

[Training API](https://github.com/lance-format/lance/blob/v14.0.3/java/src/main/java/org/lance/index/vector/VectorTrainer.java) · [Index options builder](https://github.com/lance-format/lance/blob/v14.0.3/java/src/main/java/org/lance/index/IndexOptions.java) · [Native publication tests](https://github.com/lance-format/lance/blob/v14.0.3/java/src/test/java/org/lance/index/VectorIndexTest.java)

## Mapping the protocol to Spark

1. **Resolve the input once.** On the driver, capture table identity, pinned
   version, canonical vector field ID/path, fixed dimension, metric and live
   fragment workloads. Validate model parameters before launching a job.
   The scalar planner already resolves the field and the version using
   the same handle. Retain the source version for the duration of a build.
2. **Train once for all groups.** Start with IVF_FLAT, which needs the
   centroids, then extend the same path to IVF_PQ with its additional
   codebook. Broadcast the resolved parameters and arrays or send durable
   references. A Spark broadcast can distribute a large array during one
   application. Recovery after driver loss needs a persistent copy of the
   exact trained model.
3. **Dispatch whole fragments.** Reuse the scalar planner's row-count
   balancing over ordered fragment IDs. Reopen the pinned dataset and
   namespace on each executor. Build one uncommitted segment per group and
   return its native metadata. A retry or speculative attempt may write
   additional files for that assignment. Select one successful attempt for
   each group before publication.
4. **Publish and query.** Validate field, model, disjoint coverage and union
   of the selected inputs. Recheck live coverage and publish the selected
   segments together on the driver. Inspect the returned UUIDs and the
   version the commit wrote. An append since planning can remain uncovered
   and should participate in ordinary distributed search.

Segment count affects both build and query cost. Eight segments can run
in waves on two executor slots, but a later distributed query still has
eight indexed units if every segment has live coverage. Keep the segment
count fixed when measuring the effect of more executor cores.

## Checking the result

Use the same retained version, metric and query vectors for the indexed
path and a `bypass_vector_index => true` baseline. Measure recall@k for
approximate indexes and compare reported distances after refinement. Include
two segments, an uncovered append whose nearest row wins, ties across
units, a filtered query and a worker failure before commit. Inspect the
committed UUIDs and coverage as well as result IDs. The existing Spark
tests provide fixtures for quantized mixed search, skewed top-k results
and snapshot pinning. [Index-backed search tests](../../lance-spark-base_2.12/src/test/java/org/lance/spark/search/BaseSparkDistributedVectorSearchIndexTest.java)
