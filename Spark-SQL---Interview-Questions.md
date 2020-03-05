## 1- Can we do real-time processing using Spark SQL?

Not directly, but we can register an existing RDD as a SQL table and trigger SQL queries on top of that.

## 2- What is a Spark Session?

Spark session is a unified entry point of a spark application from Spark 2.0. It provides a way to interact with various spark’s functionality with a lesser number of constructs. Instead of having a spark context, hive context, SQL context, now all of it is encapsulated in a Spark session.

## 3- What is a Sparse Vector [MLLib API]?

A local vector has integer-typed and 0-based indices and double-typed values, stored on a single machine. MLlib supports two types of local vectors: dense and sparse. A dense vector is backed by a double array representing its entry values, while a sparse vector is backed by two parallel arrays: indices and values. For example, a **vector (1.0, 0.0, 3.0)** can be represented in **dense** format as **[1.0, 0.0, 3.0]** or in **sparse** format as **(3, [0, 2], [1.0, 3.0])**, where:

* 3 is the size of the vector.
* [0, 2] are the non-zero indexes
* [1.0, 3.0] are the values of the non-zero indexes

It is used for storing non-zero entries for saving space. As explained above, besides the dimension, it has two parallel arrays:
* One for indices
* The other for values

```scala
import org.apache.spark.mllib.linalg.{Vector, Vectors}

// Create a dense vector (1.0, 0.0, 3.0).
val dv: Vector = Vectors.dense(1.0, 0.0, 3.0)
// Create a sparse vector (1.0, 0.0, 3.0) by specifying its indices and values corresponding to nonzero entries.
val sv1: Vector = Vectors.sparse(3, Array(0, 2), Array(1.0, 3.0))
// Create a sparse vector (1.0, 0.0, 3.0) by specifying its nonzero entries.
val sv2: Vector = Vectors.sparse(3, Seq((0, 1.0), (2, 3.0)))

// Converting from Sparse Vector to Dense Vector
val sv = Vectors.sparse(5, Array(0, 3), Array(1.5, -1.5))
sv.toDense

// Converting from Dense Vector into Sparse Vector
dv.toSparse()
```
Specially useful when many of the values in the original vector are zero. Also some ML Algorithms can not handle 0 values.

[source](https://spark.apache.org/docs/2.3.0/mllib-data-types.html)

## 4- Explain About Transformations And Actions In The Context Of Rdds.

* **Transformations**: Are functions executed on demand, to produce a new RDD. All transformations are followed by actions. Some examples of transformations include ```map```, ```filter``` and ```reduceByKey```.

* **Actions**: Are the results of RDD computations or transformations. After an action is performed, the data from RDD moves back to the local machine. Some examples of actions include ```reduce```, ```collect```, ```first```, and ```take```.

## 5- How Can You Minimize Data Transfers When Working With Spark?

Minimizing data transfers and avoiding shuffling helps write spark programs that run in a fast and reliable manner. The various ways in which data transfers can be minimized when working with Apache Spark are:

* **Using Broadcast Variable**- Broadcast variable enhances the efficiency of joins between small and large RDDs.
* **Using Accumulators**– Accumulators help update the values of variables in parallel while executing.
* The most common way is to avoid operations ByKey, repartition or any other operations which trigger shuffles.

Shuffle is an expensive operation since it involves disk I/O, data serialization, and network I/O.

### Why Shuffle happens?

During computations, a single task will operate on a single partition. Thus, to organize all the data for a single ```reduceByKey()``` reduce task to execute, Spark needs to perform an **all-to-all operation**. It must **read from all partitions** to find **all the values** for all keys, and then **bring together values across partitions** to compute the final result for each key.

Internally, results from individual map tasks are kept in memory until they can’t fit. Then, these are sorted based on the target partition and written to a single file. On the reduce side, tasks read the relevant sorted blocks.

When data does not fit in memory Spark will spill these tables to disk, incurring the additional overhead of disk I/O and increased garbage collection.

### What operations produce shuffle?

Operations which can cause a shuffle include **repartition** operations like ```repartition``` and ```coalesce```, ```*ByKey``` operations (except for counting) like ```groupByKey``` and ```reduceByKey```, and ```join``` operations like ```cogroup``` and ```join```.

* [`cogroup`](https://spark.apache.org/docs/latest/api/scala/index.html#org.apache.spark.rdd.PairRDDFunctions@cogroup[W1,W2,W3](other1:org.apache.spark.rdd.RDD[(K,W1)],other2:org.apache.spark.rdd.RDD[(K,W2)],other3:org.apache.spark.rdd.RDD[(K,W3)],partitioner:org.apache.spark.Partitioner):org.apache.spark.rdd.RDD[(K,(Iterable[V],Iterable[W1],Iterable[W2],Iterable[W3]))])

* [`groupWith`](https://spark.apache.org/docs/latest/api/scala/index.html#org.apache.spark.rdd.PairRDDFunctions@groupWith[W1,W2,W3](other1:org.apache.spark.rdd.RDD[(K,W1)],other2:org.apache.spark.rdd.RDD[(K,W2)],other3:org.apache.spark.rdd.RDD[(K,W3)]):org.apache.spark.rdd.RDD[(K,(Iterable[V],Iterable[W1],Iterable[W2],Iterable[W3]))])

* [`join`](https://spark.apache.org/docs/latest/api/scala/index.html#org.apache.spark.rdd.PairRDDFunctions@join[W](other:org.apache.spark.rdd.RDD[(K,W)],numPartitions:Int):org.apache.spark.rdd.RDD[(K,(V,W))]): hash partition

* [`leftOuterJoin`](https://spark.apache.org/docs/latest/api/scala/index.html#org.apache.spark.rdd.PairRDDFunctions@leftOuterJoin[W](other:org.apache.spark.rdd.RDD[(K,W)],numPartitions:Int):org.apache.spark.rdd.RDD[(K,(V,Option[W]))]): hash partition

* [`rightOuterJoin`](https://spark.apache.org/docs/latest/api/scala/index.html#org.apache.spark.rdd.PairRDDFunctions@rightOuterJoin[W](other:org.apache.spark.rdd.RDD[(K,W)],numPartitions:Int):org.apache.spark.rdd.RDD[(K,(Option[V],W))]): hash partition

* [`groupByKey`](https://spark.apache.org/docs/latest/api/scala/index.html#org.apache.spark.rdd.PairRDDFunctions@groupByKey():org.apache.spark.rdd.RDD[(K,Iterable[V])]): hash partition

* [`reduceByKey`](https://spark.apache.org/docs/latest/api/scala/index.html#org.apache.spark.rdd.PairRDDFunctions@reduceByKey(func:(V,V)=%3EV):org.apache.spark.rdd.RDD[(K,V)]): hash partition

* [`combineByKey`](https://spark.apache.org/docs/latest/api/scala/index.html#org.apache.spark.rdd.PairRDDFunctions@combineByKey[C](createCombiner:V=%3EC,mergeValue:(C,V)=%3EC,mergeCombiners:(C,C)=%3EC):org.apache.spark.rdd.RDD[(K,C)]): hash partition

* [`sortByKey`](https://spark.apache.org/docs/1.2.0/api/java/org/apache/spark/rdd/OrderedRDDFunctions.html#sortByKey(boolean,%20int)): range partition

* [`distinct`](https://spark.apache.org/docs/latest/api/scala/index.html#org.apache.spark.rdd.RDD@distinct():org.apache.spark.rdd.RDD[T])

* [`intersection`](https://spark.apache.org/docs/latest/api/scala/index.html#org.apache.spark.rdd.RDD@intersection(other:org.apache.spark.rdd.RDD[T],numPartitions:Int):org.apache.spark.rdd.RDD[T]): hash partition

* [`repartition`](https://spark.apache.org/docs/latest/api/scala/index.html#org.apache.spark.rdd.RDD@repartition(numPartitions:Int)(implicitord:Ordering[T]):org.apache.spark.rdd.RDD[T])

* [`coalesce`](https://spark.apache.org/docs/latest/api/scala/index.html#org.apache.spark.rdd.RDD@coalesce(numPartitions:Int,shuffle:Boolean,partitionCoalescer:Option[org.apache.spark.rdd.PartitionCoalescer])(implicitord:Ordering[T]):org.apache.spark.rdd.RDD[T])


## 6- Why is there a need for broadcast variables when working with Apache Spark?
These are read only variables, present in-memory cache on every machine. When working with Spark, usage of broadcast variables eliminates the necessity to ship copies of a variable for every task, so data can be processed faster. Broadcast variables help in storing a lookup table inside the memory which enhances the retrieval efficiency when compared to an RDD lookup()

## 7- What is Lineage Graph?
The RDDs in Spark, depend on one or more other RDDs. The representation of dependencies in between RDDs is know as the lineage graph. Lineage graph information is used to compute each RDD on demand, so that whenever a part of persistent RDD is lost, the data that is lost can be recovered using the lineage graph information.

## 8- What is the significance of sliding window operation?
Sliding Window controls transmission of data packets between various computer networks. Spark Streaming library provides windowed computations where the transformations on RDDs are applied over a sliding window of data. Whenever the window slides, the RDDs that fall within the particular window are combined and operated upon to produce new RDDs of the windowed DStream.

## 9- What is a Dstream?
Discretized Stream is a sequence of Resilient Distributed Datasets that represent a stream of data. Dstreams can be created from various sources like Apache Kafka, HDFS and Apache Flume. DStreams have two operations:

* Transformations that produce a new DStream
* Output operations that write data to an external system.

## 10- What is the advantage of parquet file?
Parquet file is a columnar format file that helps:
* Limit I/O operations
* Consumes less space
* Fetches only required columns

## 11- What do you understand by Pair RDD?
Special operations can be performed on RDDs in Spark using key/value pairs and such RDDs are referred to as Pair RDDs. Pair RDDs allow users to access each key in parallel. They have a ```reduceByKey()``` method that collects data based on each key in parallel. They have a ```reduceByKey()``` method that collects data based on each key and a ```join()``` method that combines different RDDs together, based on the elements having the same key.

## 12- Explain the different types of transformations on DStreams

* **Stateless Transformations:** Processing of the batch does not depend on the output of the previous batch. Examples: ```map()```, ```reduceByKey()```, ```filter()```.
* **Stateful Transformations:** Processing of the batch depends on the intermediary results of the previous batch. Examples: Transformations that depend on sliding windows.

## 13- Is Apache Spark a good fit for Reinforcement Learning?

No. Spark works well only for simple machine learning algorithms like clustering, regression and classification.

## 14- What is the difference between Persists() and Cache()?
```Persist()``` allows the user to specify the storage level whereas ```Cache()``` uses the default storage level.

## 15- What are the various levels of persistence

Apache Spark automatically persists the intermediary data from various shuffle operations, however it is often suggested that users call ```persist()``` method on the RDD in case they plan to reuse it. Spark has various persistence levels to store the RDDs on disk or in memory or as a combination of both with different replication levels. The various storage/persistence levels in Spark are:

* **DISK_ONLY** - Stores the RDD partitions only on the disk.
* **MEMORY_AND_DISK** - Stores RDD as deserialized Java objects in the JVM. In case the RDD isn’t able to fit in the memory, additional partitions are stored on the disk. These are read from here each time the requirement arises.
* **MEMORY_ONLY_SER** - Stores RDD as serialized Java objects with one-byte array per partition.
* **MEMORY_AND_DISK_SER** - Identical to MEMORY_ONLY_SER with the exception of storing partitions not able to fit in the memory to the disk in place of recomputing them on the fly when required.
* **MEMORY_ONLY** - The default level, it stores the RDD as deserialized Java objects in the JVM. In case the RDD isn’t able to fit in the memory available, some partitions won’t be cached, resulting in recomputing the same on the fly every time they are required.
* **OFF_HEAP** - Works like MEMORY_ONLY_SER but stores the data in off-heap memory.

## 16- Hadoop Uses Replication To Achieve Fault Tolerance. How Is This Achieved In Apache Spark?

Data storage model in Apache Spark is based on RDDs. RDDs help achieve fault tolerance through lineage. RDD always has the information on how to build from other datasets. If any partition of a RDD is lost due to failure, lineage helps build only that particular lost partition.

## 17- Explain About The Core Components Of A Distributed Spark Application

* Driver: The process that runs the ```main()``` method of the program to create RDDs and perform transformations and actions on them.
* Executor: The worker processes that run the individual tasks of a Spark job.
* Cluster Manager: A pluggable component in Spark, to launch Executors and Drivers. The cluster manager allows Spark to run on top of other external managers like Apache Mesos or YARN.

## 18- What Are The Disadvantages Of Using Apache Spark Over Hadoop Mapreduce?

Apache spark does not scale well for compute intensive jobs and consumes large number of system resources. Apache Spark’s in-memory capability at times comes a major roadblock for cost efficient processing of big data. Also, Spark does have its own file management system and hence needs to be integrated with other cloud based data platforms or apache hadoop.

## 19- What Are Benefits Of Spark Over Mapreduce?

* **Enhanced Speed** – MapReduce makes use of persistent storage for carrying out any of the data processing tasks. On the contrary, Spark uses in-memory processing that offers about 10 to 100 times faster processing than the Hadoop MapReduce.
* **Multitasking** – Hadoop only supports batch processing via inbuilt libraries. Apache Spark, on the other end, comes with built-in libraries for performing multiple tasks from the same core, including batch processing, interactive SQL queries, machine learning, and streaming.
* **No Disk-Dependency** – While Hadoop MapReduce is highly disk-dependent, Spark mostly uses caching and in-memory data storage.
* **Iterative Computation** – Performing computations several times on the same dataset is termed as iterative computation. Spark is capable of iterative computation while Hadoop MapReduce isn’t.


Due to the availability of in-memory processing, Spark implements the processing around 10-100x faster than Hadoop MapReduce. MapReduce makes use of persistence storage for any of the data processing tasks.

* Unlike Hadoop, Spark provides in-built libraries to perform multiple tasks form the same core like batch processing, Steaming, Machine learning, Interactive SQL queries. However, Hadoop only supports batch processing.
* Hadoop is highly disk-dependent whereas Spark promotes caching and in-memory data storage
* Spark is capable of performing computations multiple times on the same dataset. This is called iterative computation while there is no iterative computing implemented by Hadoop.

## 20- What Is The Default Level Of Parallelism In Apache Spark?

If the user does not explicitly specify then the number of partitions are considered as default level of parallelism in Apache Spark.

## 21- Explain About The Common Workflow Of A Spark Program

1. The foremost step in a Spark program involves creating input RDD's from external data.
2. Use various RDD transformations like ```filter()``` to create new transformed RDD's based on the business logic.
3. ```persist()``` any intermediate RDD's which might have to be reused in future.
4. Launch various RDD ```actions()``` like ```first()```, ```count()``` to begin parallel computation, which will then be optimized and executed by Spark.

## 22- Explain the concept of RDD (Resilient Distributed Dataset). Also, state how you can create RDDs in Apache Spark

An RDD or Resilient Distribution Dataset is a fault-tolerant collection of operational elements that are capable to run in parallel. Any partitioned data in an RDD is distributed and immutable.

Fundamentally, RDDs are portions of data that are stored in the memory distributed over many nodes. These RDDs are lazily evaluated in Spark, which is the main factor contributing to the hastier speed achieved by Apache Spark. RDDs are of two types:

1. **Hadoop Datasets**: Perform functions on each file record in HDFS (Hadoop Distributed File System) or other types of storage systems
2. **Parallelized Collections**: Extant RDDs running parallel with one another

There are two ways of creating an RDD in Apache Spark:

* By parallelizing a collection in the Driver program. It makes use of SparkContext’s ```parallelize()``` method. For instance:

```scala
val DataArray = Array(22,24,46,81,101) val DataRDD = sc.parallelize(DataArray)
```

* By means of loading an external dataset from some external storage, including HBase, HDFS, and shared file system

## 23- What do you understand by the Parquet file?

Parquet is a columnar format that is supported by several data processing systems. With it, Spark SQL performs both read as well as write operations. Having columnar storage has the following advantages:

* Able to fetch specific columns for access
* Consumes less space
* Follows type-specific encoding
* Limited I/O operations
* Offers better-summarized data

## 24- Explain how to minimize data transfers while working with Spark?

Minimizing data transfers as well as avoiding shuffling helps in writing Spark programs capable of running reliably and fast. Several ways for minimizing data transfers while working with Apache Spark are:

* Avoiding – ByKey operations, repartition, and other operations responsible for triggering shuffles
* Using Accumulators – Accumulators provide a way for updating the values of variables while executing the same in parallel
* Using Broadcast Variables – A broadcast variable helps in enhancing the efficiency of joins between small and large RDDs

## 25- Can you list down the limitations of using Apache Spark?

* It doesn’t have a built-in file management system. Hence, it needs to be integrated with other platforms like Hadoop for benefitting from a file management system
* Higher latency but consequently, lower throughput
* No support for true real-time data stream processing. The live data stream is partitioned into batches in Apache Spark and after processing are again converted into batches. Hence, Spark Streaming is micro-batch processing and not truly real-time data processing
* Lesser number of algorithms available
* Spark streaming doesn’t support record-based window criteria
* The work needs to be distributed over multiple clusters instead of running everything on a single node
* While using Apache Spark for cost-efficient processing of big data, its ‘in-memory’ ability becomes a bottleneck