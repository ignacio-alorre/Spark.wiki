A ```DataFrame``` is a Dataset organized into named columns. It is conceptually equivalent to a table in a relational database or a data frame in R/Python, but with richer optimizations under the hood. 

```DataFrames``` can be constructed from a wide array of sources such as: structured data files, tables in Hive, external databases, or existing RDDs. The DataFrame API is available in Scala, Java, Python, and R. 

In Scala and Java, a ```DataFrame``` is represented by a Dataset of Rows. In the Scala API, DataFrame is simply a type alias of Dataset[Row]. While, in Java API, users need to use Dataset<Row> to represent a DataFrame.

First step is to generate a Spark Session

```scala
import org.apache.spark.sql.SparkSession

object SparkDataframeTest extends App{

  val spark = SparkSession
    .builder()
    .appName("Dummy Script")
    .config("spark.master", "local")
    .getOrCreate()

  // Once we have Spark Session we can start generating the DataFrames

}  
```


**Script to generate a new Dataframe from a given sequence**

```scala
  val someDF = Seq(
    (1, "Roger"),
    (2, "Jon"),
    (3, "Robert"),
    (4, "Ned"),
    (5, "Arthur"),
    (6, "Trevor"),
    (7, "Franklin"),
    (8, "Michael")
  ).toDF("id", "name")

someDF.show

// Output

+---+--------+
| id|    name|
+---+--------+
|  1|   Roger|
|  2|     Jon|
|  3|  Robert|
|  4|     Ned|
|  5|  Arthur|
|  6|  Trevor|
|  7|Franklin|
|  8|  Michel|
+---+--------+

```

**Creating a DataFrame from a json file**

```scala
val newDF = spark.read.json("examples/src/main/resources/people.json")
```
