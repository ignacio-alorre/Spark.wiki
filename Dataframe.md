Script to generate a new Dataframe

```scala
import org.apache.spark.sql.SparkSession

object SparkDataframeTest extends App{

  val spark = SparkSession
    .builder()
    .appName("Dummy Script")
    .config("spark.master", "local")
    .getOrCreate()

  import spark.implicits._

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

}
```