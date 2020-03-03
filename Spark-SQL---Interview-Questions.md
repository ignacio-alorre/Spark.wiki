## 1- Can we do real-time processing using Spark SQL?

Not directly, but we can register an existing RDD as a SQL table and trigger SQL queries on top of that.

## 2- What are benefits of Spark over MapReduce?

* Due to the availability of in-memory processing, Spark implements the processing around 10-100 times faster than Hadoop MapReduce. MapReduce makes use of persistence storage for any of the data processing tasks.
* Unlike Hadoop, Spark provides in-built libraries to perform multiple tasks for the same core like batch processing, Streaming, Machine Learning, Interactive SQL queries. However Hadoop only supports batch processing.
* Hadoop is highly disk-dependent whereas Spark promotes caching and in-memory data storage
* Spark is capable of performing computations multiple times on the same dataset. This is called iterative computation.

## 3- What is a Sparse Vector [MLLib API]?

A local vector has integer-typed and 0-based indices and double-typed values, stored on a single machine. MLlib supports two types of local vectors: dense and sparse. A dense vector is backed by a double array representing its entry values, while a sparse vector is backed by two parallel arrays: indices and values. For example, a **vector (1.0, 0.0, 3.0)** can be represented in **dense** format as **[1.0, 0.0, 3.0]** or in **sparse** format as **(3, [0, 2], [1.0, 3.0])**, where 3 is the size of the vector.

```scala
import org.apache.spark.mllib.linalg.{Vector, Vectors}

// Create a dense vector (1.0, 0.0, 3.0).
val dv: Vector = Vectors.dense(1.0, 0.0, 3.0)
// Create a sparse vector (1.0, 0.0, 3.0) by specifying its indices and values corresponding to nonzero entries.
val sv1: Vector = Vectors.sparse(3, Array(0, 2), Array(1.0, 3.0))
// Create a sparse vector (1.0, 0.0, 3.0) by specifying its nonzero entries.
val sv2: Vector = Vectors.sparse(3, Seq((0, 1.0), (2, 3.0)))
```
[source](https://spark.apache.org/docs/2.3.0/mllib-data-types.html)


