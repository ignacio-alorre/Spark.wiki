## Shuffling

Since we have our data distributed among several nodes, some data transfer will occur when we perform a ```groupBy``` or ```groupByKey```. For example:

```scala
val pairs = sc.parallelize(List((1, "one"), (2, "two"), (3, "three")))
pairs.groupByKey()
// res2: org.apache.spark.rdd.RDD[(Int, Iterable[String])]
//  = ShuffledRDD[16] at groupByKey at <console>:37
```

This action of moving data from one node to another because of the grouped with its key is called **shuffling**. This action can enormous hit the performance, since Spark must send data from one node to another, producing a lot of **Latency**.

### Grouping and Reducing Example

```scala
case class CFFPurchase(customerId: Int, destination: String, price: Double)
```

Assume we have an RDD of the purchases that users of the Swiss train company's, the CFF's, mobile app have made in the past month.

```scala
val purchasesRDD: RDD[CFFPurchase] = sc.textFile(...)
```

**Goal**: Calculate to things: how many trips, and how much money was spent by each individual customer over the course of the month

```scala
// Returns: Arra[(Int, (Int, Double))]
val purchasesPerMonth =
	purchasesRDD.map(p => (p.customerId, p.price)) // Pair RDD
	            .groupByKey() // groupByKey returns RDD[(K, Iterable[V])]
		    .map(p => (p._1, (p._2.size, p._2.sum)))
		    .collect() // Calling an action to kick off the computation
```

Let's see how an example dataset could be distributed in the cluster. The original data look like:

data1

Data distributed among three nodes:

data2

Distributed data after executing the initial ```map()``` function to convert the initial data into ```PairRDD``

data3

Now comes the ```groupByKey()```. We will create now collections of values, where each values goes to its corresponding unique key. This implies moving (key,values) pairs across the network. Since we have tree nodes and three keys, each node will be the home of one single key.

data4

### Improving the performance of the previous scenario

We can try to ```reduce``` the data before the shuffle, reducing in this way the amount of data we have to send over the network.

We can use ```reduceByKey```. ```reduceByKey``` can be thought of as a combination of first doing ```groupByKey``` and then reduce on all the values grouped per key. It's more efficient though, than using each separately. We'll see how in the following example.

```scala
def reduceByKey(func: (V, V) => V): RDD[(K, V)]
```

Let's apply this new method to the original script. Notice that the function passed to map has changed. Now it is 
p => (p.customerId, (1, p.price))

```scala
// Returns: Arra[(Int, (Int, Double))]
val purchasesPerMonth =
	purchasesRDD.map(p => (p.customerId, (1, p.price))) // Pair RDD
		    .reduceByKey((v1, v2) => (v1._1 + v2._1, v1._2 + v2._2))
		    .groupByKey() // groupByKey returns RDD[(K, Iterable[V])]
		    .map(p => (p._1, (p._2.sum, p._2.sum)))
		    .collect() // Calling an action to kick off the computation
```

Now the original data will apply a ```reduceByKey``` operation first in the nodes, as below

data 5
data 6

Then it will be shuffle again during the groupByKey, but this time will be a reduced amount 

data7

**Benefits**

* By reducing the dataset first, the amount of data sent over the network duing the shuffle is greatly reduced.

* This can result in non-trivial gains in performance when the data sets are really big.

**Benchmark on a real cluster groupByKey vs reduceByKey**

data8

## Shuffling

For the previous example:

```scala
val purchasesPerMonth =
	purchasesRDD.map(p => (p.customerId, p.price)) // Pair RDD
	            .groupByKey()
```

Grouping all values of key-value pairs with the same key requires collecting all key-values pairs with the same key on the same machine.

**How does Spark know which key to put in which machine?**

By default, Spark uses hash partitioning to determine which key-value pair should be sent to which machine.

## Partitioning

The data within an RDD is split into several partitions.

**Properties of partitions:**

* Partitions **never span multiple machines**, i.e., tuples in the same partition are guaranteed to be on the same machine
* Each machine in the cluster contains one or more partitions
* The number of partitions to use is configurable. By default, it equals the total number of cores on all executors nodes. For example if you have 4 machines and each machine has 6 cores, the number of partitions will be 24.

**Two kinds of partitioning available in Spark**

* Hash partitioning
* Range partitioning

Customizing a partitioning is only possible in Pair RDDs, since partitions as based on keys.

### Hash Partitioning

Using again the same example:

```scala
val purchasesPerCust = 
	purchasesRDD.map(p => (p.customerId, p.price)) // Pair RDD
		    .groupByKey()
```

```groupByKey``` first computes per tuple (k, v) its partition p:

```
p = k.hashCode() % numPartitions // The number of partitions by default is numMachines * numCoresPerMachine
```

Then, all tuples in the same partition p are sent to the machine hosting p.

**Intuition: hash partitioning attempts to spread data evenly across partitions based on the key**

### Range Partitioning

Pair RDDs may contain keys that have an ordering defined. For example: Int, Char, String...

For such RDDs, range partitioning may be more efficient.

Using a range partitioner, keys are partitioned according to:

1. An ordering for keys
2. A set of sorted ranges of keys

Property: tuples with keys in the same range appear on the same machine.

### Hash Partitioning Example.

Consider...
* a Pair RDD, with keys [8, 96, 240, 400, 401, 800] and a desired number of partitions of 4.
* suppose that hashCode() is the identity (n.hashCode() == n), which means:
   ```p = k % 4```

In this case, hash partitioning distributes the keys as follows among the partitions:

partition 0: [8, 96, 240, 400, 800]<br>
partition 1: [401]<br>
partition 2: []<br>
partition 3: []<br>

The result is a very unbalanced distribution which hurts performance.

### Range Partitioning Example.

Using range partitioning the distribution can be improved significantly:

* Assumptions: (a) keys non-negative, (b) 800 is biggest key in the RDD.
* Set of ranges: [1, 200], [201, 400], [401, 600], [601, 800]

In this case, range partitioning distributes the keys as follows among the partitions:

partition 0: [8, 96]<br>
partition 1: [240, 400]<br>
partition 2: [401]<br>
partition 3: [800]<br>

The resulting partitioning is much more balanced.

### Partitioning Data

**How do we set a partitioning for our data?**

There are two ways to create RDDs with specific partitionings:

* 1. Call partitionBy on an RDD, providing an explicit Partitioner
* 2. Using transformations that return RDDs with specific partitiones

### Partitioning Data partitionBy() Example

Invoking ```partitionBy``` creates an RDD with a specified partitioner. Example:

```
val pairs = purchasesRdd.map(p => (p.customerId, p.price))

val tunedPartitioner = new RangePartitioner(8, pairs) # We want to have 8 partitions
val partitioned = pairs.partitionBy(tunedPartitioner).persist()
```

**Notice the *persist()*, the answer is spark semantics and tendency to reevaluate chains of transformations again and again. This data would be shuffled over the network and partitioned again and again. With ```persist`` we're saying to Spark once you move the data around in the network and repartition it just keep it where it is, persist it in memory. Else you'd easily find yourself accidentally re-partitioning your data in every iteration completely unknowingly.**

Creating a ```RangePartitioner()``` requires:

* Specifying the desired number of partitions
* Providing a Pair RDD with ordered keys. This RDD is sampled to create a suitable set of sorted ranges.

**AGAIN!!: The result of partitionBy should be persisted. Otherwise, the partitioning is repeatedly applied (involving shuffling!) each time the partitioned RDD is used.**

### Partitioning Data Using Transformations

**Partitioner from parent RDD:**
Pair RDDs that are the result of a transformation on a partitioned Pair RDD typically is configured to use the hash partitioner that was used to construct it

**Automatically-set partitioners:**
Some operations on RDDs automatically result in an RDD with known partitioner - for when it makes sense.

For example, by default, when using ```sortByKey```, a ```RangePartitioner``` is used. Further, the default partitioner when using ```groupByKey```, is a ```HashPartitioner```, as we saw earlier.



