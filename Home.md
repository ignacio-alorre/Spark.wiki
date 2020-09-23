### How Spark Works
* [Spark Model of Parallel Computing: RDDs](https://github.com/ignacio-alorre/Spark/wiki/Spark-Model-of-Parallel-Computing:-RDDs)
  * Lazy Evaluation
  * In-Memory Persistence and Memory Management
  * Immutability and the RDD Interface
  * Types of RDDs
  * Functions on RDDs: Transformations Versus Actions
  * Wide Versus Narrow Dependencies
* [Spark Job Scheduling]() TODO
  * Resource Allocation Across Applications
  * The Spark Application
* [The Anatomy of a Spark Job]() TODO
  * The DAG
  * Jobs
  * Stages
  * Tasks

### Effective Transformations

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

