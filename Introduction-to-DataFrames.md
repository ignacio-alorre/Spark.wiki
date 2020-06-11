First let's create two ```dataframes``` from two sequences

```scala
import spark.implicits._

val scoresSector1Df = Seq(
  (3, "Aby"),
  (5, "Barney"),
  (8, "Charly"),
  (9, "Dubby")
).toDF("score", "name")

val scoresSector2Df = Seq(
  (6, "Zoey"),
  (2, "Wilson"),
  (7, "Vicky"),
  (5, "Trevor")
).toDF("score", "name")
``` 

### Union()

Now let's union those dataframes

```scala
val scoresRegionDf = scoresSector1Df.union(scoresSector2Df)
//org.apache.spark.sql.Dataset[org.apache.spark.sql.Row] = [score: int, name: string]

scoresRegionDf.show

+-----+------+
|score|  name|
+-----+------+
|    3|   Aby|
|    5|Barney|
|    8|Charly|
|    9| Dubby|
|    6|  Zoey|
|    2|Wilson|
|    7| Vicky|
|    5|Trevor|
+-----+------+
```

### Select()

Selects a subset of the dataframe columns

```scala
scoresRegionDf.select("score").show

+-----+
|score|
+-----+
|    3|
|    5|
|    8|
|    9|
|    6|
|    6|
|    2|
|    7|
|   12|
|    5|
+-----+
```

### Filter()

Select a subset of the dataframe rows

```scala
scoresRegionDf.filter($"name" === "Barney" || $"name" === "Vicky").show

+-----+------+
|score|  name|
+-----+------+
|    5|Barney|
|    7| Vicky|
+-----+------+
```

### Where()

This clause is equivalent to filter()

```scala
scoresRegionDf.where($"name" === "Barney" || $"name" === "Vicky").show

+-----+------+
|score|  name|
+-----+------+
|    5|Barney|
|    7| Vicky|
+-----+------+
```

###

### Sort()

Sort the rows in the dataframe based on the values of a given column

```scala
scoresRegionDf.sort($"name".asc).show

+-----+------+
|score|  name|
+-----+------+
|    3|   Aby|
|    5|Barney|
|    9|Charly|
|    8|Charly|
|    6|Dwight|
|    5|Trevor|
|   12|  Uson|
|    7| Vicky|
|    2|Wilson|
|    6|  Zoey|
+-----+------+
```

### Agg()

Used to sum values. It will return a single row dataframe

```scala
val scoreSum = scoresRegionDf.agg("score" -> "sum")
//org.apache.spark.sql.DataFrame = [sum(score): bigint]

scoreSum.show
+----------+
|sum(score)|
+----------+
|        63|
+----------+
```

