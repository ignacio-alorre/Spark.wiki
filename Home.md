
### Effective Transformations

* [Narrow Versus Wide Transformations](https://github.com/ignacio-alorre/Spark/wiki/Narrow-Vs-Wide-Transformations)
  * Implications for Performance
  * Implications for Fault Tolerance
  * The Special Case of coalesce

* [What Type of RDD Does Your Transformation Return?]()

* [Minimizing Object Creation]()
  * Reusing Existing Objects
  * Using Smaller Data Structures

* [Iterator-to-Iterator Transformations with mapPartitions]()
  * What Is an Iterator-to-Iterator Transformation?
  * Space and Time Advantages
  * An Example

* [Set Operations]()

* [Reducing Setup Overhead]()
  * Shared Variables
  * Broadcast Variables
  * Accumulators

* [Reusing RDDs]()
  * Cases for Reuse
  * Deciding if Recompute Is Inexpensive Enough
  * Types of Reuse: Cache, Persist, Checkpoint, Shuffle Files

