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

## In-Memory persistence and Memory Management

* The greatest Spark's performance advantage over MapReduce occurs when repeated computations is required. Much of this performance increase is due to Spark's use of in-memory persistence.

* Rather than writing to disk between each pass through the data, Spark has the option of keeping the data on the executors loaded into memory. 

* That way, the data on each partition is available in-memory each time it needs to be accessed.

Spark offers three options for memory management:

* **In memory as deserialized Java objects**: Store objects in RDDs as the original deserialized Java objects that are defined by the driver program. This form of in-memory storage is the fastest since it reduces serialization time. However it may not be the most memory efficient, since it requires the data to be stored as objects.

* **As serialized data**: Spark objects are converted into streams of bytes as they are moved around the network. This approach may be slower since serialized data is more CPU-intensive to read than deserialized data; However, it is often more memory efficient, since it allows the user to choose a more efficient representation. Kryo serialization can be even more space efficient.

* **On disk**: RDDs whose partitions are too large to be stored in RAM on each of the executors can be written to disk. This is slower for repeated computations, but can be more fault-tolerant for long sequences of transformations, and may be the only feasible option for enormous computations.


The ```persist()``` function in the RDD lets the user control how the RDD is stored. By default, ```persist()``` stores an RDD as deserialized objects in memory, but the user can pass one of the numerous storage options to the ```persist()``` function to control how the RDD is stored.

## Reliability - Fault Tolerance [TODO]

Spark operates on data in fault-tolerant file systems like HDFS and S3. Basic fault-tolerant semantic of Spark are:

* Since Apache Spark RDD is an immutable dataset, each Spark RDD remembers the lineage of the deterministic operation that was used on fault-tolerance input dataset to create it
* If due to a worker node failure any partition of an RDD is lost, then the partition can be re-computed from the original fault-tolerant dataset using the lineage of operations

To achieve fault tolerance for all the generated RDDs, the achieved data replicates among multiple Spark executors in worker nodes in the cluster 




**Main features of Spark**

* Open Source
* Allows execution in Parallel
* Scalable
* In-memory computing
* Powerful caching
* Can be used for Real-time

**Spark Eco-System**

<img src="/ignacio-alorre/Spark/blob/master/_img/tutorial/sparkEco.png" alt="sparkEco" width="800"/>

**Why RDD?**

In iterative distributed computing, that is processing the data over multiple jobs, we need to reuse or share the data among multiple jobs. The replications and serializations make the process much slower. This is avoid with **in-memory data sharing**

**What is RDD?**

RDD represent a collection of items distributed across many compute nodes that can be manipulated in parallel. They are Spark's main programming abstraction.

Each dataset presented in an RDD is devided into logical partitions which may be computed in different nodes inside the cluster. So it is possible to compute actions or transformation on the entire dataset parallely, leaving Spark to take care of the distribution.

RDD are resilient, and can recover from failure, sicne same data is replicated among multiple executor nodes.

RDD are immutable, that is once created can not be modified

**Features of RDD**

<img src="/ignacio-alorre/Spark/blob/master/_img/tutorial/intr2.png" alt="intr2" width="800"/>

**Ways to create RDD**

* Parallelized Collections

```scala
val data = Array(1, 2, 3, 4, 5)
// Parallelize the data using 5 partitions
val distData = sc.parallelize(data,5)
```

* From RDDs

```scala
val arr = Array(1,2,3,4,5)
val myRDD = sc.parallelize(arr)
val newRDD = myRDD .map(element => (element*2))
```

* External Data

```scala
val distFile = sc.textFile("data.txt")
```

**RDD Operation**

RDD support two type of operations:

* Transformations
* Actions

**RDD Transformation**

Spark Transformation is a function that produces new RDD from the existing RDDs. It takes RDD as input and produces one or more RDD as output.

Applying transformation built an *RDD lineage*, with the entire parent RDDs of the final RDD(s). RDD lineage, also known as *RDD operator graph* or *RDD dependency graph*. It is a logical execution plan i.e., it is Directed Acyclic Graph (DAG) of the entire parent RDDs of RDD.

Transformations are lazy in nature, they get executed when we call an action. 

After the transformation, the resultant RDD is always different from its parent RDD. It can be smaller (e.g. *filter*, *count*, *distinct*, *sample*), bigger (e.g. *flatMap*, *union*, *cartesian*) or same size (e.g. map)

There are two types of transformations:

* **Narrow transformation** - All the elements that are required to compute the records in single partition live in the singlepartition of the parent RDD. A limited subset of partition is used to calculate the result.

<img src="/ignacio-alorre/Spark/blob/master/_img/tutorial/intr3.png" alt="intr3" width="800"/>

* **Wide transformation** - In wide transformation, all the elements that are required to compute the records in the single partition may live in many partitions of parent RDD.

<img src="/ignacio-alorre/Spark/blob/master/_img/tutorial/intr4.png" alt="intr4" width="800"/>


## Spark vs MapReduce

Spark performs from 10x to 100x times faster than MapReduce. Here are some of the reasons:

1. One of the main limitations of **MapReduce** is that it **persists** the **full dataset** to **HDFS after running each job**. This is very expensive, because it incurs both three times (for replication) the size of the dataset in disk I/O and a similar amount of network I/O. **Spark** takes a more holistic view of a pipeline of operations. When the **output of** an **operation needs to be fed into another operation**, Spark **passes** the **data directly** without writing to persistent storage. This is an innovation over MapReduce that came from Microsoft's Dryad paper, and is not original to Spark.

2. The main innovation of **Spark** was to introduce an **in-memory caching abstraction**. This makes Spark **ideal** for **workloads** where **multiple operations access the same input data**. Users can instruct Spark to cache input data sets in memory, so they don't need to be read from disk for each operation.

3. What about Spark jobs that would boil down to a single MapReduce job? In many cases also these run faster on Spark than on MapReduce. The primary advantage **Spark** has here is that it can **launch tasks much faster**. **MapReduce starts a new JVM for each task**, which can take seconds with loading JARs, JITing, parsing configuration XML, etc. **Spark keeps** an **executor JVM running on each node**, so launching a task is simply a matter of making an RPC to it and passing a Runnable to a thread pool, which takes in the single digits of milliseconds.

4. Spark uses "lazy evaluation" to form a directed acyclic graph (DAG) of consecutive computation stages. In this way, the execution plan can be optimized, e.g. to minimize shuffling data around. In contrast this should be done manually in MapReduce by tuning each MR step


Lastly, a common misconception probably worth mentioning is that Spark somehow runs entirely in memory while MapReduce does not. This is simply not the case. Spark's shuffle implementation works very similarly to MapReduce's: each record is serialized and written out to disk on the map side and then fetched and deserialized on the reduce side.


**When to use MapReduce**<br>
* Linear Processing of large Dataset
* No intermediate Solution required

**When to use Apache Spark**<br>
* Fast and interactive data processing
* Joining Datasets
* Graph processing
* Iterative jobs
* Real-time processing
* Machine Learning

Sources:

* https://www.xplenty.com/blog/apache-spark-vs-hadoop-mapreduce/
* https://www.quora.com/What-makes-Spark-faster-than-MapReduce/answer/Sandy-Ryza?ch=10&share=58fbd419&srid=388l
* https://www.youtube.com/watch?v=VSbU7bKfNkA&list=PL9ooVrP1hQOGyFc60sExNX1qBWJyV5IMb&index=2&t=0s
* https://spark.apache.org/docs/latest/rdd-programming-guide.html#resilient-distributed-datasets-rdds
* https://data-flair.training/blogs/spark-rdd-operations-transformations-actions/



