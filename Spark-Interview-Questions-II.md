### 1- What are the features of RDD, that makes RDD an important abstraction of Spark?

RDD (Resilient Distributed Dataset) is a basic abstraction in Apache Spark. Spark RDD is an immutable, partitioned collection of elements on the cluster which can operates in parallel.

Each RDD is characterized by five main properties :

Below operations are lineage operations.

* List or Set of partitions.
* List of dependencies on other (parent) RDD
* A function to compute each partition

Below operations are used for optimization during execution.

* Optional preferred location [i.e. block location of an HDFS file] [it’s about data locality] 
* Optional partitioned info [i.e. Hash-Partition for Key/Value pair –> When data shuffled how data will travel]

### 2- List out the ways of creating RDD in Apache Spark

There are three ways to create RDD

* By Parallelizing collections in the driver program
* By loading an external dataset
* Creating RDD from already existing RDDs

**<u>Create RDD By Parallelizing collections</u>**

```scala
val rdd1 = Array(1,2,3,4,5)
val rdd2 = sc.parallelize(rdd1)
```

**<u>Create by loading an external Dataset</u>**

**csv**

```scala
import org.apache.spark.sql.SparkSession

val spark =  SparkSession.builder.appName("AvgAnsTime").master("local").getOrCreate()
val dataRDD = spark.read.csv("path/of/csv/file").rdd
```

**json**

```scala
val dataRDD = spark.read.json("path/of/json/file").rdd
```

**textFile**

```scala
val dataRDD = spark.read.textFile("path/of/text/file").rdd
```

**<u>Creating RDD from existing RDD</u>**

Transformation mutates one RDD into another RDD, thus transformation is the way to create an RDD from already existing RDD.

```scala
val words=spark.sparkContext.parallelize(Seq("the", "quick", "brown", "fox", "jumps", "over", "the", "lazy",
 "dog"))
val wordPair = words.map(w => (w.charAt(0), w))
wordPair.foreach(println)
```

### 3- Explain Transformation in RDD. How is lazy evaluation helpful in reducing the complexity of the System?

Transformations are lazy evaluated operations on RDD that create one or many new RDDs, e.g. map, filter, reduceByKey, join, cogroup, randomSplit. Transformations are functions which take an RDD as the input and produces one or many RDDs as output. They don’t change the input RDD as RDDs are immutable and hence cannot change or modify but always produces new RDD by applying the computations operations on them. By applying transformations you incrementally build an RDD lineage with all the ancestor RDDs of the final RDD(s).

Transformations are lazy, i.e. are not executed immediately. Transformations can execute only when actions are called. After executing a transformation, the result RDD(s) will always be different from their ancestors RDD and can be smaller (e.g. filter, distinct, sample), bigger (e.g. flatMap, union, cartesian) or the same size (e.g. map) or it can vary in size.

RDD allows you to create dependencies between RDDs. Dependencies are the steps for producing results in a program. Each RDD in lineage chain, string of dependencies has a function for operating its data and has a pointer dependency to its ancestor RDD. Spark will divide RDD dependencies into stages and tasks and then send those to workers for execution.

### 4- What are the types of Transformation in Spark RDD Operations?

**<u>Narrow transformations:</u>**

* Each partion of the parent RDD is used by at most one partition of the child RDD.

* No shuffling of data across the nodes in the cluster

Transformations with narrow dependencies:

* map
* mapValues
* flatMap
* filter
* mapPartitions
* mapPartitionsWithIndex

In the image below we have the parent RDD (RDD1), which has got 2 partitions stored in 2 different nodes. After applying the narrow transformation on RDD1 we generate RDD2, which also have 2 partitions in the same 2 nodes.

img

**<u>Wide Transformations</u>**

* Each partition of the parents RDD may be depend on multiple child partitions

* Each partition may belong to different nodes, resulting in shuffling of data across nodes in the Spark cluster

Transformations with wide dependencies

* cogroup
* groupWith
* join
* leftOuterJoin
* rightOuterJoin
* groupByKey
* reduceByKey
* combinedByKey
* distinct
* intersection
* repartition
* coalesce

img


The scheduler will examine the type of dependencies and group the narrow dependency RDD into a unit of processing called a stage. Wide dependencies will span across consecutive stages within the execution and require the number of partition of the child RDD to be explicitly specified.

img

A typical execution sequence is as follows:

* **1** RDD is created originally from external data sources (e.g. HDFS, Local file ... etc) 
* **2** RDD undergoes a sequence of TRANSFORMATION (e.g. map, flatMap, filter, groupBy, join), each provide a different RDD that feed into the next transformation. 
* **3** Finally the last step is an ACTION (e.g. count, collect, save, take), which convert the last RDD into an output to external data sources The above sequence of processing is called a lineage (outcome of the topological sort of the DAG). 

**Note:**: Each RDD produced within the lineage is immutable. In fact, unless if it is cached, it is used only once to feed the next transformation to produce the next RDD and finally produce some action output.


**Fault Resilience in Spark**

Fault resiliency in Spark takes a different approach. First of all, as a large scale compute cluster, Spark is not meant to be a large scale data cluster at all. Spark makes two assumptions of its workload:

* The processing time is finite (although the longer it takes, the cost of recovery after fault will be higher) 
* Data persistence is the responsibility of external data sources, which keeps the data stable within the duration of processing. 

Spark has made a tradeoff decision that in case of any data lost during the execution, it will re-execute the previous steps to recover the lost data. However, this doesn't mean everything done so far is discarded and we need to start from scratch at the beginning. We just need to re-executed the corresponding partition in the parent RDD which is responsible for generating the lost partitions (In case of narrow dependencies, this resolved to the same machine).

Notice that the re-execution of lost partition is exactly the same as the lazy evaluation of the DAG, which starts from the leaf node of the DAG, tracing back the dependencies on what parent RDD is needed, eventually tracking all the way to the source node. Recomputing the lost partition is done in a similar way, but taking partition as an extra piece of information to determine which parent RDD partition is needed.

However, re-execution across wide dependencies can touch a lot of parent RDD across multiple machines and may cause re-execution of everything. To mitigate this, Spark persist the intermediate data output from a Map phase before it shuffle them to different machines executing the reduce phase. In case of machine crash, the re-execution (from another surviving machine) just need to trace back to fetch the intermediate data from the corresponding partition of the mapper's persisted output. Spark also provide a checkpoint API to explicitly persist intermediate RDD so re-execution (when crash) doesn't need to trace all the way back to the beginning. In future, Spark will perform check-pointing automatically by figuring out a good balance between the latency of recovery and the overhead of check-pointing based on statistical result.

### 5- What is the reason behind Transformation being lazy operation in Apache Spark RDD? How is it useful?

Whenever a transformation operation is performed in Apache Spark, it is lazily evaluated. It won't execute until an action is performed. Apache Spark just adds an entry of the transformation operation to the DAG (Directed Acyclic Graph) of computation, which of computation, which is a directed finite graph with no cycles. In this DAG, all the **operations** are **classified into different stages**, with **no shuffling of data in a single stage**.

By this way, Spark can optimize the execution by looking at the DAG at its entirety, and return the appropriate result to the driver program.

For example, consider a 1TB of a log file in HDFS containing errors, warnings, and other information. Below are the **operations** being performed in the driver program **to fetch the first error message**:

* Creating an RDD of this log file
* Performing a ```flatmap()``` operation on this RDD to split the data in the log file based on tab delimiter.
* Performing a ```filter()``` operation to extract data containing only error messages
* Perform ```first()``` operation to fetch only the first error message.

If all the transformations in the above driver program are eagerly evaluated, then:

* The whole log file will load into memory
* All of the data within the file will split base on the tab, now either it needs to write the output of ```flatMap()``` somewhere or keep it in the memory. Spark needs to wait until the next operation is performed with the resource blocked for the upcoming operation 
* Apart from this, for each and every operation spark need to scan all the records, like for ```flatMap()``` process all the records then again process them in filter operation

On the other hand, if all the transformations are lazily evaluated Spark will look at the DAG on the whole and prepare the execution plan for the application, now this plan will optimize the operation will combine/merge into stages then the execution will start. The optimized plan created by Spark improves job’s efficiency and overall throughput.

By this **lazy evaluation in Spark**, the number of **switches between driver program and cluster is also reduced** thereby saving time and resources in memory, and also there is an increase in the speed of computation.

### 6- What is RDD lineage graph? How is it useful in achieving Fault Tolerance?

The RDD Lineage Graph or RDD operator graph could be a graph of the entire parent RDDs of an RDD. It’s engineered as a result of materializing transformations to the RDD and then creating a logical execution set up.

The RDDs in Apache Spark rely on one or a lot of alternative RDDs. The illustration of dependencies in between RDDs is understood because of the lineage graph. Lineage graph info is employed to cypher every RDD on demand, so whenever a district of persistent RDD is lost, {the data | the info | the info} that’s lost will recover using the lineage graph information.

### 7- Explain the various Transformation on Apache Spark RDD like distinct(), union(), intersection(), and subtract().

**distnct()** Used when you want only unique elements in a RDD

```scala
val d1 = sc.parallelize(List("c","c","p","m","t"))
val result = d1.distnct()
result.foreach{println}

// Output:
// p
// t
// m
// c
```

**union()** Outputs RDD which contains the data from both sources. If the duplicates are present in the input RDD, an output of union() transformation will contain duplicate also which can fix using distinct().

```scala
val u1 = sc.parallelize(List("c","c","p","m","t"))
val u2 = sc.parallelize(List("c","m","k"))
val result = u1.union(u2)
result.foreach{println}

// Output
// c
// c
// p
// m
// t
// c
// m
// k
```

**intersection()** It returns the elements which are present in both the RDDs and remove all the duplicate including duplicated in single RDD

```scala
val is1 = sc.parallelize(List("c","c","p","m","t"))
val is2 = sc.parallelize(List("c","m","k"))
val result = is1.union(is2)
result.foreach{println}

// Output:
// m
// c
```

**subtract()** returns an RDD that has an only value present in the first RDD and not in second RDD.

```scala
val s1 = sc.parallelize(List("c","c","p","m","t"))
val s2 = sc.parallelize(List("c","m","k"))
val result = s1.subtract(s2)
result.foreach{println}

// Output
// t
// p
```

### 8- What is the FlatMap Transformation in Apache Spark RDD? -TODO: Add examples-

```flatMap()``` is a transformation operation in Apache Spark to create an RDD from existing RDD. It takes one element from an RDD and can produce 0, 1 or many outputs based on business logic. So if we perform ```map()``` operation on an RDD of length N, output RDD will also be of length N. But for FlatMap operation output RDD can be of different lenght based on business logic.

We could also say ```flatMap()``` transforms an RDD of length N into a collection of N collectios, then flattens into a single RDD of results.

### 9- Explain first() operation in Apache Spark RDD

It is an action and returns the first element of the RDD




**Sources**

* https://data-flair.training/blogs/apache-spark-interview-questions/
* https://github.com/vaquarkhan/Apache-Kafka-poc-and-notes/wiki/Wide-vs-Narrow-Dependencies