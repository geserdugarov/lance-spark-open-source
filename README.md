# Apache Spark Connector for Lance

The Apache Spark Connector for Lance allows Apache Spark to efficiently read datasets stored in Lance format.
By using the Apache Spark Connector for Lance, you can leverage Apache Spark's powerful data processing, SQL querying, 
and machine learning training capabilities on the AI data lake powered by Lance.

For more details, please visit the [documentation website](https://lance.org/integrations/spark).

For development setup and contribution guidelines, please see [CONTRIBUTING.md](CONTRIBUTING.md).

For the driver and executor paths behind scans, writes, search and index creation,
see the [connector architecture guide](plans/docs/00-overview.md).
The [distributed execution plan](plans/distributed-mode.md) covers size-bounded
scans, recoverable index builds and distributed index maintenance.
