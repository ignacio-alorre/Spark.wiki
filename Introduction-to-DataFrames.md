First let's create two ```dataframes``` from two sequences

```scala
val scoresSector1Df = Seq(
  (3, "Aby"),
  (5, "Barney"),
  (8, "Charly"),
  (9, "Charly"),
  (6, "Dwight")
).toDF("score", "name")

val scoresSector2Df = Seq(
  (6, "Zoey"),
  (2, "Wilson"),
  (7, "Vicky"),
  (12, "Uson"),
  (5, "Trevor")
).toDF("score", "name")
``` 

Now let's union those dataframes

```scala
val scoresRegionDf = scoresSector1Df.union(scoresSector2Df)
\\ org.apache.spark.sql.Dataset[org.apache.spark.sql.Row] = [score: int, name: string]

scoresRegionDf.show
+-----+------+
|score|  name|
+-----+------+
|    3|   Aby|
|    5|Barney|
|    8|Charly|
|    9|Charly|
|    6|Dwight|
|    6|  Zoey|
|    2|Wilson|
|    7| Vicky|
|   12|  Uson|
|    5|Trevor|
+-----+------+
```