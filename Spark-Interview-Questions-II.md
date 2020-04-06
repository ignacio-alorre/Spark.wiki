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

