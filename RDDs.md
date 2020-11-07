## Introduction

* Spark represents large datasets as **RDDs [immutable, distributed collections of objects]** which are **stored in the executors (or slave nodes)**. The **objects** that **comprise RDDs** are called **partitions** and may be (but do not need to be) **computed on different nodes** of a distributed system.

* The Spark execution engine itself distributes data across the executors for a computation.

* Rather than evaluating each transformation as soon as specified by the driver program, Spark evaluates RDDs lazily, computing RDD transformations only when the final RDD data needs to be computed (often by writing out to storage or collecting an aggregate to the driver).

* Spark can keep an RDD loaded in-memory on the executor nodes throughout the life of Spark application for faster access in repeated computations.

* RDDs are immutable, so transforming an RDD returns a new RDD rather than modifying the original one

## Lazy Evaluation

* Other systems for in-memory storage are based on "fine-grained" updates to mutable objects, i.e., calls to a particular cell in a table by storing intermediate results.

* However, evaluation of RDDs is completely lazy. Spark does not begin computing the partitions until an action is called.

* An action is a Spark operation that returns something other than an RDD, triggering  evaluation of partitions and possible returning some output to a non-Spark system (outside of the Spark executors); for example, bringing data back to the driver or writting data to an external storage storage system.

* Actions trigger the scheduler, which builds a directed acyclic graph (called the DAG), based on the dependencies between RDD transformations.

* Spark evaluates an action y working backward to define the series of steps it has to take to produce each object in the final distributed dataset (each partition)

* Using this series of steps, called the execution plan, the scheduler computes the missing partitions for each state until it computes the result

**Note** Not all transformations are 100% lazy. ```sortByKey``` needs to evaluate the RDD to determine the range of data, so it involves both a transformation and an action.

### Performance and usability advantages of lazy evaluation

* Lazy evaluation allows Spark to combine operations that don’t require communication with the driver (called transformations with one-to-one dependencies) to avoid doing multiple passes through the data

* Suppose a Spark program calls a ```map``` and a ```filter``` function on the same RDD. Spark can send the instructions for both the ```map``` and the ```filter``` to each executor. 

* Then Spark can perform both the ```map``` and ```filter``` on each partition, which requires accessing the records only once, rather than sending two sets of instructions and accessing each partition twice, therefore reducing the computational complexity.

* The lazy evaluation paradigm is also easier to implement compared with MapReduce, where developer needs to consolidate the mapping operations. Spark let us in a few lines chain together operations with narrow dependencies and let the Spark evaluation engine do the work of consolidating them.

### Lazy evaluation and debugging

* Lazy evaluation has important consequences for debugging since ti means that a Spark program will fail only at the point of action.

* **Note**: Because of lazy evaluation, stack traces from failed Spark jobs (specially when embedded in larger systems) will often appear to fail consistently at the point of the action, even if the problem in the logic occurs in a transformation much earlier in the program.

### In-Memory persistence and Memory Management

* The greatest Spark's performance advantage over MapReduce occurs when repeated computations is required. Much of this performance increase is due to Spark's use of in-memory persistence.

* Rather than writing to disk between each pass through the data, Spark has the option of keeping the data on the executors loaded into memory. 

* That way, the data on each partition is available in-memory each time it needs to be accessed.

Spark offers three options for memory management:

* **In memory as deserialized Java objects**: Store objects in RDDs as the original deserialized Java objects that are defined by the driver program. This form of in-memory storage is the fastest since it reduces serialization time. However it may not be the most memory efficient, since it requires the data to be stored as objects.

* **As serialized data**: Spark objects are converted into streams of bytes as they are moved around the network. This approach may be slower since serialized data is more CPU-intensive to read than deserialized data; However, it is often more memory efficient, since it allows the user to choose a more efficient representation. Kryo serialization can be even more space efficient.

* **On disk**: RDDs whose partitions are too large to be stored in RAM on each of the executors can be written to disk. This is slower for repeated computations, but can be more fault-tolerant for long sequences of transformations, and may be the only feasible option for enormous computations.


The ```persist()``` function in the RDD lets the user control how the RDD is stored. By default, ```persist()``` stores an RDD as deserialized objects in memory, but the user can pass one of the numerous storage options to the ```persist()``` function to control how the RDD is stored.


## Immutability and the RDD Interface

RDDs can be created in three ways:
* By transforming an existing RDD
* From a ```SparkContext```, which is the API's gateway to Spark for your application. Options are using ```makeRDD```/```parallelize``` methods or by reading from stable storage
* Converting a ```DataFrame``` or ```Dataset```

The ```SparkContext``` represents the connection between a Spark cluster and one running Spark application.

Spark uses five main properties to represent an RDD. 
* [Required] List of partition objects that make up the RDD
* [Required] Function for computing an iterator of each partition
* [Required] List of dependencies on other RDDs
* [Optional] Partitioner, for RDDs of rows of key/value pairs represented as Scala tuples
* [Optional] list of preferred locations

Most likely you will be using predefined RDD transformations. 

These five properties correspond to the follwoing five methods available to the end user (you):

* ```partitions()```: Returns an array of the partition objects that make up the parts of the distributed dataset. In the case of an RDD with a partitioner, the value of the index of each partition will correspond to the value of the ```getPartition()``` function for each key in the data associated with that partition

* ```iterator(p, parentIters)```: Computes the elements of partition ```p``` given iterators for each of its parent partitions. This function is called in order to compute each of the partitions in this RDD. **Note** This method is used by Spark when computing actions, not directly by the user.

* ```dependencies()```: Returns a sequence of dependency objects. The dependencies let the scheduler know how this RDD depends on other RDDs. There are two kinds of dependencies: 
  * **narrow dependencies**, which represent partitions that depend on one or a small subset of partitions in the parent
  * **wide dependencies**, which are used when a partition can only by computed by shuffling data in the cluster

* ```partitioner()```: Returns a Scala Option type of a partitioner object if the RDD has a function between element and partititon associated with it, such as hashPartitioner. This function returns ```None``` for all RDDs that are not of type tuple (do not represent key/value data)

* ```preferredLocations(p)```: Returns information about the data locality of a partition ```p```. Specifically, this function returns a sequence of strings representing some information about each of the nodes where the split ```p``` is stored.

## Types of RDDs

* The abstract class RDD contains not only the five core functions of RDDs, but also those transformations and actions that are available to all RDDs, such as ```map``` and ```collect```. 

* Functions defined only on RDDs of a particular type are defined in several RDD function classes, including ```PairRDDFunctions```, ```OrderedRDDFunctions``` and ```GroupedRDDFunctions```. 

* You can find out the type of RDD by using the ```toDebugString``` function, which is defined on all RDDs. This will tell you what kind of RDD you have and provide a list of its parent RDDs

## Functions on RDDs: Transformations vs Actions

* **Actions**: Are functions that return something that is not an RDD, including a side effect
* **Transformation**: Are functions that return another RDD

* Each Spark program must contain an action, since actions either bring information back to the driver or write the data to stable storage. Actions are what force evaluation of a Spark program. Persist calls also force evaluation, but usually do not mark the end of the Spark job. Actions that bring data back to the driver include ```collect```, ```count```, ```collectAsMap```, ```sample```, ```reduce``` and ```take```

* **Note** Some of these actions do not scale well, since they can cause memory errors in the driver. In general, it is best to use actions like ```take```, ```count``` and ```reduce```, which bring back a fixed amount of data to the driver, rather than ```collect``` or ```sample```

* Actions that write to storage include ```saveAsTextFile```, ```saveAsSequenceFile``` and ```saveAsObjectFile```.

* Functions that return nothing, suck as ```foreach``` are also actions, since they force the execution of a Spark job.

* Most of the power of the Spark API is in its transformations. Spark transformations are coarse-grained transformations used to ```sort```, ```reduce```, ```group```, ```filter``` and ```map``` distributed data


## Wide vs Narrow Dependencies

* Transformations fall into two categories: transformations with narrow dependencies and transformations with wide dependencies

* Narrow transformations are those in which each partition in the child RDD has simple, finite dependencies on partitions in the parent RDD. Dependencies are only narrow if they can be determined at design time, irrespective of the value of the records in the parent partitions, and if each parent has at most one child partition.

* Specifically, partitions in narrow transofmations can either depend on one parent (such in the ```map``` operator), or a unique subset of the parent partitions that is know at design time (```coalesce```).

* **Narrow Transformations** can be executed on an arbitraty subset of the data without any information about the other partitions.

* **Wide Transformations** can not be executed on arbitraty rows and instead require the data to be partitioned in a particular way, e.g. according to value of their key. For example, records have to be partitioned so that keys in the same range are on the same partition, Transformations with wide dependencies include ```sort```, ```reduceByKey```, ```groupByKey```, ```join``` and anything which calls the ```rePartition``` function

* When Spark already knows the data is partitioned in a certain way, operations with wide dependencies do not cause a shuffle.

* Below we have a diagram which illustrate narrow dependencies in which each child partition depends on a know subset of parent partitions. The left represents a dependency graph of narrow transformations (such as ```map```, ```filter```, ```mapPArtitions``` and ```flatMap```). On the upper right are dependencies between partitions for ```coalesce```.

* **Note** that a transformation can still qualify as narrow if the child partitions may depend on multiple parent partitions, so long as the set of parent partitions can be determined regardless of the values of the data in the partitions

<img src="/ignacio-alorre/Spark/blob/master/_img/rdd/img1.png" alt="img1" width="600"/>

* The below diagram shows wide dependencies between partitions. In this case the child partitions depend on an arbitrary set of parent partitions.
The wide dependencies cannot be known fully before the data is evaluated. In contrast to the ```coalesce``` operation, data is partitioned
according to its value. 

<img src="/ignacio-alorre/Spark/blob/master/_img/rdd/img2.png" alt="img2" width="600"/>

* ```join``` function can have wide or narrow dependencies depending on how the two parent RDD are partitioned