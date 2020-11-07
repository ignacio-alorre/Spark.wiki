## How Spark Works

* [Features and Concepts]() TODO

* [Architecture ]()TODO

* [Spark Job Scheduling]() TODO
  * Resource Allocation Across Applications
  * The Spark Application

* [The Anatomy of a Spark Job]() TODO
  * The DAG
  * Jobs
  * Stages
  * Tasks

## Spark SPIs

* [RDDs](https://github.com/ignacio-alorre/Spark/wiki/Spark-Model-of-Parallel-Computing:-RDDs)
  * Lazy Evaluation [Remove]
  * In-Memory Persistence and Memory Management [Remove]
  * Immutability and the RDD Interface
  * Types of RDDs
  * Functions on RDDs: Transformations Versus Actions
  * Wide Versus Narrow Dependencies

* [Dataframes]() TODO
Take parts from DataFrames, Datasets and Spark SQL 

from existing information related with Spark from other other wikipages

* [Datasets]()
Take parts from DataFrames, Datasets and Spark SQL 

* [RDDs vs Dataframes vs Datasets]

## Working with Key/Value Data (TODO: divide into topics, and complete the pending part)

## Effective Transformations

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

## Joins [divide into topics]

## Interview Questions

