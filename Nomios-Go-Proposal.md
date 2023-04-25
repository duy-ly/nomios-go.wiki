# 1. Motivation:
CDC keeps an integral part of event sourcing architecture. CDC will capture every change from source database and publish these changes to Kafka topics immediately so that the replication pipeline can replicate these events to the reader side, and then to other downstream services with very low latency (lag time).
The common CDC choice is Debezium Connector that is deployed on a Kafka-Connect cluster with the single-thread processing model has some limitless:
* Capture limit rate. The rate of change on each connector has the limit of 5k change per second.
* Complexity operation. We must deploy many connectors for a list of tables on a database to gain more total throughput captured from that database.
* Resource not efficient. The single thread processing model doesn't use the resources efficiently: we only use a CPU core for each connector, and then it cause the rate limit, also we can not use other free CPU cores.

In this proposal, we will propose a CDC solution for resolving all three above limitless. We will build a new architecture to capture a flow of change from MySQL binlog more efficiently, we also propose the way to deploy new connector but still don't make overall architecture more complexity.
