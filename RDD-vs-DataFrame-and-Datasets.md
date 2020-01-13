## Resilient Distributed Dataset (RDD)

An RDD is an immutable distributed collection of elements of your data, partitioned across nodes in your cluster that can be operated in parallel with a low-level API that offers transformations and actions.

**When to use RDDs**

* You want low-level transformation and actions and control on your dataset
* Your data is unstructured, such as media streams or streams of text
* You want to manipulate your data with functional programming constructs than domain specific expressions
* You dont' care about imposing a schema, such as columnar format, while processing or accessing data attributes by name or column
* You can forgo some optimization and performance benefits available with DataFrames and Datasets for structured and semi-structured data
* If you need end-to-end type safety or work a lot with types, which don't have built-in encoders, RDD API is a natural choice.
* You may prefer RDD when order of execution is important (you can create your own planner rules with SQL, but it is much more effort) or you need low level control (like user defined Partitioners).
* You need fine-grained control over the physical distribution of data (custom partitioning of data)

**DataFrames**

Like an RDD, a DataFrame is an immutable distributed collection of data. Unlike an RDD, data is organized into named columns, like a table in relational database. Designed to make large data sets processing even easier, DataFrame allows developers to impose a structure onto a distributed collection of data, allowing higher-level abstraction; it provides a domain specific language API to manipulate your distributed data.

**Datasets**

Dataset takes on two distinct APIs characteristics:
* A strongly-typed API
* An untyped API

**Benefits of Dataset APIs**

*1. Static-typing and runtime type-safety*
Consider static-typing and runtime safety as spectrum, with SQL least restrictive to Dataset most restrictive. For instance, in your Spark SQL string queries, you won't know a syntax error until runtime (which could be costly), whereas in DataFrames and Datasets you can catch errors at compile time (which saves developer-time and costs). **Note:** if you invoke a function in DataFrame that is not part of the API, the compiler will catch it. However, it won't detect a non-existing column name until runtime.

At the far end of the spectrum is Dataset, most restrictive. Since Dataset APIs are all expressed as lambda functions and JVM typed objects, any mismatch of typed-parameters will be detected at compile time. Also, you analysis error can be tected at compile time too, when using Datasets, hence saving developer-time and costs.

<img src="/ignacio-alorre/Spark/blob/master/_img/rdd/sql-vs-dataframes-vs-datasets-type-safety-spectrum.png" alt="img1" width="300"/>




**Source**

* https://databricks.com/blog/2016/07/14/a-tale-of-three-apache-spark-apis-rdds-dataframes-and-datasets.html
* https://github.com/databricks/Spark-The-Definitive-Guide
