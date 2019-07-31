Spark session is a unified **entry point** of a spark application from Spark 2.0. It provides a way to interact with various spark’s functionality with **less number of constructs**. Instead of having a spark context, hive context, SQL context... now all of it is encapsulated in a Spark session.

**Before** Spark 2.0, **Spark Context** was the **entry point** of any spark application and used **to access all spark features** and **needed a sparkConf** which had all the **cluster configs and parameters** to create a Spark Context object. We could primarily create just RDDs using Spark Context and we had to create specific spark contexts for any other spark interactions. For SQL SQLContext, hive HiveContext, streaming Streaming Application. 

```scala
// Before Spark 2.0
val conf = new SparkConf().setMaster(master).setAppName(appName)
val sc = new SparkContext(conf)

val sqlContext = new org.apache.spark.sql.SQLContext(sc)
val hiveContext = new org.apache.spark.sql.hive.HiveContext(sc)
val ssContext = new org.apache.spark.streaming.StreamingContext(sc)
```

In a nutshell, **Spark session** is a **combination** of all these **3** different **contexts**. Internally, **Spark session** **creates** a new **SparkContext** for **all** the **operations** and also **all** the above-mentioned **contexts can be accessed using the SparkSession object**.

```scala
import org.apache.spark.sql.SparkSession

val spark = SparkSession
  .builder()
  .appName("Dummy App")
  .config("spark.master", "local")
  .enableHiveSupport()
  .getOrCreate()
```

The spark session builder will try to get a spark session if there is one already created or will create a new one and assigns the newly created SparkSession as the global default. 

In the script above ```enableHiveSupport()``` here is similar to creating a ```HiveContext``` and all it does is enables access to ```Hive metastore```, ```Hive serdes```, ```Hive udfs```...

**Note**: We don't have to create a spark session object when using spark-shell. It is already created for us with the variable spark.

We can later access the different contexts using the spark session object.

```scala
spark.sparkContext
spark.sqlContext
```

We can still access the spark's configurations using spark session the same way

```scala
val mConf = spark.conf
```






Sources:
* https://spark.apache.org/docs/2.1.1/programming-guide.html
* https://www.quora.com/What-is-the-difference-between-spark-context-and-spark-session
* https://medium.com/@achilleus/spark-session-10d0d66d1d24

