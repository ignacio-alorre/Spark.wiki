## 1- How Spark Works

* [Architecture and Features](https://github.com/ignacio-alorre/Spark/wiki/Architecture-and-Features)
  * [Apache Spark Architecture](https://github.com/ignacio-alorre/Spark/wiki/Architecture-and-Features#apache-spark-architecture)
  * [Apache Spark Features](https://github.com/ignacio-alorre/Spark/wiki/Architecture-and-Features#apache-spark-features)
  * [Apache Spark vs MapReduce](https://github.com/ignacio-alorre/Spark/wiki/Architecture-and-Features#apache-spark-vs-mapreduce)

* [Spark Job Scheduling](https://github.com/ignacio-alorre/Spark/wiki/Spark-Job-Scheduling)
  * Resource Allocation Across Applications
  * The Spark Application

* [The Anatomy of a Spark Job](https://github.com/ignacio-alorre/Spark/wiki/The-Anatomy-of-a-Spark-Job)
  * The DAG
  * Jobs
  * Stages
  * Tasks

## 2- Spark APIs

* [RDDs](https://github.com/ignacio-alorre/Spark/wiki/RDDs)
  * [Immutability and the RDD Interface](https://github.com/ignacio-alorre/Spark/wiki/RDDs#immutability-and-the-rdd-interface)
  * [Types of RDDs](https://github.com/ignacio-alorre/Spark/wiki/RDDs#types-of-rdds)
  * [Functions on RDDs: Transformations Versus Actions](https://github.com/ignacio-alorre/Spark/wiki/RDDs#functions-on-rdds-transformations-vs-actions)
  * [Wide Versus Narrow Dependencies](https://github.com/ignacio-alorre/Spark/wiki/RDDs#wide-vs-narrow-dependencies)

* [Dataframes]() TODO
Take parts from DataFrames, Datasets and Spark SQL 

from existing information related with Spark from other other wikipages

* [Datasets]()
Take parts from DataFrames, Datasets and Spark SQL 

* [RDDs vs Dataframes vs Datasets]

## 3- Working with Key/Value Data (TODO: Complete the pending part and add images where required, it is still unfinished this topic)

* The Goldilocks Example
* Actions on Key/Value Pairs
* What's so Dangerous About the groupByKey Function
* Choosing an Aggregation Operation
* Multiple RDD operations
* Partitioners and Key/Value Data
* Dictionary of Ordered RDD operations
* Secondary sort and repartitionAndSortWithinPartitions
* Straggler Detection and Unbalanced Data


## 4- Effective Transformations

* [Narrow Versus Wide Transformations](https://github.com/ignacio-alorre/Spark/wiki/Narrow-Vs-Wide-Transformations)
  * Implications for Performance
  * Implications for Fault Tolerance
  * The Special Case of coalesce

* [What Type of RDD Does Your Transformation Return?](https://github.com/ignacio-alorre/Spark/wiki/What-Type-of-RDD-Does-Your-Transformation-Return%3F)

* [Minimizing Object Creation](https://github.com/ignacio-alorre/Spark/wiki/Minimizing-Object-Creation)
  * Reusing Existing Objects
  * Using Smaller Data Structures

* [Iterator-to-Iterator Transformations with mapPartitions](https://github.com/ignacio-alorre/Spark/wiki/Iterator-to-Iterator-Transformations-with-mapPartitions)
  * What Is an Iterator-to-Iterator Transformation?
  * Space and Time Advantages
  * An Example

* [Set Operations](https://github.com/ignacio-alorre/Spark/wiki/Set-Operations)

* [Shared Variables](https://github.com/ignacio-alorre/Spark/wiki/Shared-Variables)
  * Broadcast Variables
  * Accumulators

* [Reusing RDDs](https://github.com/ignacio-alorre/Spark/wiki/Reusing-RDDs)
  * Cases for Reuse
  * Deciding if Recompute Is Inexpensive Enough
  * Types of Reuse: Cache, Persist, Checkpoint, Shuffle Files

## 5- Joins

* [Core Spark Joins](https://github.com/ignacio-alorre/Spark/wiki/Joins#core-spark-joins)
* [Spark SQL Joins](https://github.com/ignacio-alorre/Spark/wiki/Joins#spark-sql-joins)

## 6- Interview Questions
* Block 1
* Block 2

## 7- Templates
* [Dataframe Schema](https://github.com/ignacio-alorre/Spark/wiki/Dataframe-Schema)
* [Config Parameters](https://github.com/ignacio-alorre/Spark/wiki/Config-Parameters)