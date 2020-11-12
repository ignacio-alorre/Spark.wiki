A Spark application consists of a driver process, where high-level Spark logic is written, and a series of executors processes that can be scattered across the nodes of a cluster.

Spark program runs in the driver node and sends some instructions to the executors. One Spark cluster can run several Spark applications concurrently.

Spark applications can run multiple concurrent jobs. Jobs correspond to each action called on an RDD in a given application.

## Resource Allocation Across Applications

* **Static Allocation**: Each application is allotted a finite maximum of resources on the cluster and reserves them for the duration of the application (as long as the SparkContext is running)

* **Dynamic Allocation**: Executors are added and removed from a Spark application as needed, based on a set of heuristics for estimated resource requirements.

## The Spark Application

It is a set of Spark jobs defined by one ```SparkContext``` in the driver program. A Spark application begins when a ```SparkContext``` is started. 

When ```SparkContext``` is started, a driver and a series of executors are started on the worker nodes of the cluster. Each executor is its own JVM. An executor cannot span multiple nodes, although one node may contains several executors.

 