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

**Source**

* https://databricks.com/blog/2015/07/15/introducing-window-functions-in-spark-sql.html