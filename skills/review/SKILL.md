---
name: review
description: Review Lance Spark patches or commit ranges for Spark API compatibility, distributed query correctness, native resources, publication semantics, and test coverage.
---

# Review Lance Spark

Trace the changed SQL, catalog or DataFrame entry point through the driver,
the serialized work, the executor and the result Spark exposes. For a finding,
identify the trigger, code location and observable effect. Use the module
POM and concrete suite for the Spark/Scala pair under review. [Repository conventions](../../AGENTS.md) · [Build and test commands](../../CONTRIBUTING.md)

## Reads and search

- Compare the driver and worker dataset opens. Check branch plus numeric
  version, projected fields, filter, namespace table ID and credential
  refresh. An append between planning and execution can expose an executor
  that reopens the head.
- Check which predicates Spark still evaluates. A local limit before a
  residual filter can lose rows. A local top-k or offset needs whole-query
  reasoning. Row-address pruning must account for stable `_rowid` values
  that do not encode a fragment.
- For distributed `VECTOR_SEARCH`, trace selection of a compatible index,
  segment UUIDs, uncovered fragments, metric, `fast_search`, prefilter and
  the global sort and limit. Compare a mixed indexed/flat result with an
  exact scan of the same version. Full-text and hybrid searches have their
  own routing rules. [Vector search](../../docs/src/operations/dql/vector-search.md) · [Full-text search](../../docs/src/operations/dql/search.md) · [Hybrid search](../../docs/src/operations/dql/hybrid-search.md)

## Writes and index publication

- Inspect the version used for fragment creation and for the transaction.
  Follow a failed task and a retry through `WriterCommitMessage` collection.
  For staged creates/replaces, trace the catalog's final commit. For Arrow
  changes, check reader, batch and allocator ownership on success and failure.
- For a segmented scalar build, check canonical field ID/path, pinned
  build version, one successful result per assignment and the live coverage
  reported after publication. A fragment rewrite during a build can retire
  some or all of its inputs. For refresh, also check retained segments and
  method parameters. [Create index](../../docs/src/operations/ddl/create-index.md) · [Refresh index](../../docs/src/operations/ddl/refresh-index.md)
- For backfills, check the fragment and physical row address carried by the
  source, including deletions. Check the stored Arrow type and metadata when
  Spark widens an unsigned type or exposes a fixed-size vector as an array.

## Compatibility and evidence

Inspect the version-specific callers when a patch changes a Catalyst node,
constructor or parser. Direct case-class `copy` calls can compile locally
and fail on another Spark binary. For a Lance API change, check the Java
binding pinned by the root POM and the bundle that runs it on executors.

Use the affected real-dataset suite and SQL/DataFrame examples to verify
behavior. Check user-facing configuration and operation docs against the
implementation. For prose changes, build MkDocs and follow repository links
from their rendered pages, including contributor notes outside the site.
