Window functions allow users of Spark SQL to calculate results such as the rank of a given row or a moving average over a range of input rows. They significantly improve the expressiveness of Spark’s SQL and DataFrame APIs.

## What are Window Functions?

Before 1.4, there were two kinds of functions supported by Spark SQL that could be used to calculate a single return value:

* **Built-in** functions or UDFs, such as ```substr``` or ```round```, take values from a single row as input, and they generate a single return value for every input row. 
* **Aggregate** functions, such as ```SUM``` or ```MAX```, operate on a group of rows and calculate a single return value for every group.

Just with these two types there was a wide range of operations that cannot be expressed. Specifically, there was no way to both operate on a group of rows while still returning a single value for every input row. This limitation makes it hard to conduct various data processing tasks like calculating a moving average, calculating a cumulative sum, or accessing the values of a row appearing before the current row. Fortunately for users of Spark SQL, ```window``` functions fill this gap.

At its core, a **window function calculates a return value for every input row of a table based on a group of rows, called the Frame**. Every input row can have a unique frame associated with it. This characteristic of window functions makes them more powerful than other functions and allows users to express various data processing tasks that are hard (if not impossible) to be expressed without window functions in a concise way. Now, let’s take a look at two examples.

Suppose that we have a ```productRevenue``` table as shown below:

img

We want to answer two questions:

* **1.** What are the best-selling and the second best-selling products in every category?
* **2.** What is the difference between the revenue of each product and the revenue of the best-selling product in the same category of that product?

For the first question we need to rank products in a category based on their revenue, and to pick the best selling and the second best-selling products based the ranking.

For the second question, to calculate the revenue difference for a product, we need to find the highest revenue value from products in the same category for each product.

## Using Window Functions

Spark SQL supports three kinds of window functions:
* **ranking functions**
* **analytic functions**
* **aggregate functions**

The available ranking functions and analytic functions are summarised in the table below. For aggregate functions, users can use any existing aggregate function as a window function

|                    | SQL          | DataFrame API |
|--------------------|--------------|---------------|
| **Ranking functions**  | rank         | rank          |
|                    | dense_rank   | denseRank     |
|                    | percent_rank | percentRank   |
|                    | ntile        | ntile         |
|                    | row_number   | rowNumber     |
| **Analytic functions** | cume_dist    | cumeDist      |
|                    | first_value  | firstValue    |
|                    | last_value   | lastValue     |
|                    | lag          | lag           |
|                    | lead         | lead          |

To use window functions, users need to mark the function to be used as a window functions by either:

* Adding an *OVER* clause after a supported function in SQL, e.g ```avg(revenue) OVER ...```
* Calling the over method on a supported function in the DataFrame API, e.g. ```rank().over()```

Once a function is marked as a window function, the next key step is to define the **Window Specification** associated with this function. A window specification defines which rows are included in the frame associated with a given row. A window specification includes three parts:

1. **Partitioning Specification**: Controls which rows will be in the same partition with the given row. Also, the user might want to make sure all rows having the same value for the category column are collected to the same machine before ordering and calculating the frame. If no partitioning specification is given, then all data must be collected to a single machine.

2. **Ordering Specification**: Controls the way that rows in a partition are ordered, determining the position of the given row in its partition.

3. **Frame Specification**: States which rows will be included in the frame for the current input row, based on their relative position to the current row. For example, "the three rows preceding the current row to the current row" describes a frame including the current input row and three rows appearing before the current row.

In ```SQL```, the ```PARTITION BY``` and ```ORDER BY``` keywords are used to specify partitioning expressions for the partitioning specification, and ordering expressions for the ordering specification, respectively. The SQL syntax is shown below.

```
OVER (PARTITION BY ... ORDER BY ...)
```

In the DataFrame API, we provide utility functions to define a window specification:

```
val windowSpec = 
  Window
    .partitionBy(...)
    .orderBy(...)
```

In addition to the ordering and partitioning, users need to define:
* The start boundary of the frame
* The end boundary of the frame
* The type of frame

There are 5 types of boundaries:
* ```UNBOUNDED PRECEDING```
* ```UNBOUNDED FOLLOWING```
* ```CURRENT ROW```
* ```<value> PRECEDING```
* ```<value> FOLLOWING```

UNBOUNDED PRECEDING and UNBOUNDED FOLLOWING represent the first row of the partition and the last row of the partition, respectively. For the other three types of boundaries, they specify the offset from the position of the current input row and their specific meanings are defined based on the type of the frame. 

There are 2 types of frames:
* ```ROW``` - Based on *physical offsets* from the position of the current input row
* ```RANGE``` - Based on *logical offsets* from the position of the current input row

**ROW frame**

ROW frames are based on physical offsets from the position of the current input row, which means that ```CURRENT ROW```, ```<value> PRECEDING```, or ```<value> FOLLOWING``` specifies a physical offset. If ```CURRENT ROW``` is used as a boundary, it represents the current input row. ```<value> PRECEDING``` and ```<value> FOLLOWING``` describes the number of rows appear before and after the current input row, respectively. The following figure illustrates a ROW frame with a ```1 PRECEDING``` as the start boundary and ```1 FOLLOWING``` as the end boundary (```ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING``` in the SQL syntax).

<img src="/ignacio-alorre/Spark/blob/master/_img/general/row1.png" alt="row1" width="600"/>


**RANGE frame**

RANGE frames are based on logical offsets from the position of the current input row, and have similar syntax to the ROW frame. A logical offset is the difference between the value of the ordering expression of the current input row and the value of that same expression of the boundary row of the frame. Because of this definition, when a RANGE frame is used, only a single ordering expression is allowed. Also, for a RANGE frame, all rows having the same value of the ordering expression with the current input row are considered as same row as far as the boundary calculation is concerned.

Now, let’s take a look at an example. In this example, the ordering expressions is ```revenue```; the start boundary is ```2000 PRECEDING```; and the end boundary is ```1000 FOLLOWING``` (this frame is defined as ```RANGE BETWEEN 2000 PRECEDING AND 1000 FOLLOWING``` in the SQL syntax). The following five figures illustrate how the frame is updated with the update of the current input row. Basically, for every current input row, based on the value of revenue, we calculate the revenue range ```[current revenue value - 2000, current revenue value + 1000]```. All rows whose revenue values fall in this range are in the frame of the current input row.

<img src="/ignacio-alorre/Spark/blob/master/_img/general/range1.png" alt="range1" width="600"/><br>
<img src="/ignacio-alorre/Spark/blob/master/_img/general/range2.png" alt="range2" width="600"/><br>
<img src="/ignacio-alorre/Spark/blob/master/_img/general/range3.png" alt="range3" width="600"/><br>
<img src="/ignacio-alorre/Spark/blob/master/_img/general/range4.png" alt="range4" width="600"/><br>
<img src="/ignacio-alorre/Spark/blob/master/_img/general/range5.png" alt="range5" width="600"/>


**Source**

* https://jaceklaskowski.gitbooks.io/mastering-spark-sql/spark-sql-functions-windows.html
* https://databricks.com/blog/2015/07/15/introducing-window-functions-in-spark-sql.html 