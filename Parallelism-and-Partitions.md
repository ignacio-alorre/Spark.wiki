## What are partitions

Apache Spark’s Resilient Distributed Datasets (RDD) are a collection of various data that are so big in size, that they cannot fit into a single node and should be partitioned across various nodes. Apache Spark automatically partitions RDDs and distributes the partitions across different nodes. They are evaluated lazily (i.e, the execution will not start until an action is triggered which increases manageability, saves computation and thus increases optimization and speed) and the transformations are stored as directed acyclic graphs (DAG). So, every action on the RDD will make Apache Spark recompute the DAG.

It’s important to understand the characteristics of partitions in Apache Spark so that it will guide you in achieving better performance, debugging and error handling.

Here are some of the basics of partitioning:

* Every node in a Spark cluster contains one or more partitions.
* The number of partitions used in Spark is configurable and having too few (causing less concurrency, data skewing and improper resource utilization) or too many (causing task scheduling to take more time than actual execution time) partitions is not good. By default, it is set to the total number of cores on all the executor nodes.
* Partitions in Spark do not span multiple machines.
* Tuples in the same partition are guaranteed to be on the same machine.
* Spark assigns one task per partition and each worker can process one task at a time.

## Hash partitioning vs. range partitioning in Apache Spark

Apache Spark supports two types of partitioning **hash partitioning** and **range partitioning**. Depending on how keys in your data are distributed or sequenced as well as the action you want to perform on your data can help you select the appropriate techniques. There are many factors which affect partitioning choices like:

* **Available resources** — Number of cores on which task can run on.
* **External data sources** — Size of local collections, Cassandra table or HDFS file determine number of partitions.
* **Transformations used to derive RDD** — There are a number of rules to determine the number of partitions when a RDD is derived from another RDD.

It is important to be completely aware of your business data, its keys and physical resources on Spark processing, most importantly network, CPU and memory.

Let's look at some common pitfalls when working with Apache Spark partitioning:

**Sources**

* https://www.talend.com/blog/2018/03/05/intro-apache-spark-partitioning-need-know/