# 1. Motivation:
CDC keeps an integral part of event sourcing architecture. CDC will capture every change from source database and publish these changes to Kafka topics immediately so that the replication pipeline can replicate these events to the reader side, and then to other downstream services with very low latency (lag time).
The common CDC choice is Debezium Connector that is deployed on a Kafka-Connect cluster with the single-thread processing model has some limitless:

* Capture limit rate. The rate of change on each connector has the limit of 5k change per second.
* Complexity operation. We must deploy many connectors for a list of tables on a database to gain more total throughput captured from that database.
* Resource not efficient. The single thread processing model doesn't use the resources efficiently: we only use a CPU core for each connector, and then it cause the rate limit, also we can not use other free CPU cores.

In this proposal, we will propose a CDC solution for resolving all three above limitless. We will build a new architecture to capture a flow of change from MySQL binlog more efficiently, we also propose the way to deploy new connector but still don't make overall architecture more complexity.

# 2. Proposed Change
## 2.1. Main components
### 2.1.1. Source
Source is a component that is responsible for stream events. Source pull data change events from a data store (MySQL) and start an event stream inside Nomios.
Before building a Source for MySQL, we need to know how MySQL master-slave works.

[[/images/image2022-6-29_10-23-22.png]]

Just before each transaction that updates data completes on the master, the master records the changes in its binary log. MySQL writes transactions serially in the binary log. After writing the events to the binary log, the master tells the storage engine(s) to commit the transactions.

The next step is that the replica starts a worker thread, called the I/O slave thread. The I/O thread opens an ordinary client connection to the master, then starts a special binlog dump process. The binlog dump process reads events from the master’s binary log, then writes to a local file called relay log. If it catches up to the master, it goes to sleep and waits for the master to signal it when there are new events.

After that, the replica replays events from the relay log to apply changes to its own data.

**To stream data change events, Nomios needs to join the MySQL database cluster as a simplified slave, so it can start binlog dump process to reads events.**

[[/images/mysql_source.png]]

Nomios use package [go-mysql](https://github.com/go-mysql-org/go-mysql) as a Binlog client. This package is the most common choice.

**Event mapper**

EventMapper maps binlog raw event to NomiosEvent to produce a new stream.

Example of raw binlog events.

```
SHOW BINLOG EVENTS IN 'mysql-bin.000002' limit 100;
```
[[/images/binlog_event.png]]

* Gtid: Global transaction id event, can be interpreted as starting a transaction.
* Query: Executed query
* Table_map: This event precedes each row operation event and maps a table definition to a number, where the table definition consists of database name, table names, and additional metadata information.
* Write_rows: The insert row operation, contains table id and row data.
* Update_rows: The insert row operation, contains table id and row data.
* Xid: End transaction


Based on above data, EventMapper will produce related Nomios Events. For almost cases, 1 ROW event (Write_rows, Update_rows, Delete_rows) will produce 1 Nomios Event. But for batch insert of batch update query, 1 ROW event can produce more than one Nomios Event. Sometimes you could see a lot of Nomios Event mapped from a little number of binlog events.

A Nomios Event contains:

* Event metadata: includes table schema, the binlog position, the gtid, and also the timestamp that event occurs. This metadata will be used to convert column values, transform events to CDC records, and several other actions
* Row value: the row data before changes and after changes. The row value is converted from raw binlog data to a corresponding Java type. For example, MySQL TINYINT type should be converted to short Java data type, enum value (0, 1, 2) should map to a string value.

```
public abstract class NomiosEvent {
    private final Metadata metadata;
 
    protected final Row before;
    protected final Row after;
}
 
public class MysqlMetadata implements Metadata {
    private final TableSchema tableSchema;
    private final BinlogPosition binlogPosition;
    private final String gtid;
    private final long serverId;
    /**
     * Timestamp in milliseconds
     */
    private final long timestamp;
}
```

Some binlog events will produce no Nomios Event, but those events can help Nomios understand more about the current state of Mysql, and give some corresponding action. For example:

* ROTATE: Signals the logs are being rotated. This means that either the server was restarted, or the binlog has transitioned to a new file. In either case, subsequent table numbers will be different than those seen to this point. Nomios should clear its table schema cache.
* STOP: MySQL server stopped.
* INCIDENT: MySQL incident occur.


### 2.1.2. Consumer pool
To publish events to Kafka Cluster, we set up a Kafka Producer with the below configuration:

```
// For durability.
// The number of acknowledgments the producer requires the leader to have received before considering a request complete.
props.setProperty("acks", "all");
 
// For in-order delivery.
// The maximum number of unacknowledged requests the client will send on a single connection before blocking.
props.setProperty("max.in.flight.requests.per.connection", "1");
```

Our events store in Kafka Cluster in multiple partitions. Each broker acts as a leader for some of its partitions and a follower for others so the load is well balanced within the cluster. Write record will be sent to the leader, leader write the record to its local log then the followers passively replicate the leader.

Acks is the number of acknowledgments the producer requires the leader to have received before considering a request complete. This controls the durability of records that are sent. `acks=all` means the leader will wait for the full set of in-sync replicas to acknowledge the record. This guarantees that the record will not be lost as long as at least one in-sync replica remains alive. This is the strongest available guarantee.

[[/images/kafka_arc.png]]

Events should be delivery to Kafka in correct order. Kafka producer needs to be connected to the broker which is leader for the partition that the consumer/producer wants to read/write. For each connection, the producer should send requests one by one. Allowing retries without setting `max.in.flight.requests.per.connection` to 1 will potentially change the ordering of records because if two batches are sent to a single partition, and the first fails and is retried but the second succeeds, then the records in the second batch may appear first.

**Using thread pool**
A major performance bottleneck identified through benchmarking on the system was events publishing. The Source streaming throughput is very high, because the essence of this action is just reading and parsing data (that is very fast). The Source streaming throughput only depends on Mysql write performance (that can reach 20k write per second).

To increase publish throughput, Nomios use multiple producer, running in a thread pool to scale the number of connections, with 5 producers, we may have 5x connections and 5x concurrent request sent to Kafka cluster. Before enter the thread pool, events will be partitioned by a router, using a simple hash function apply to the event primary keys, to ensure that event is route balanced to all threads. All events with the same key will go to the same thread, then will be stored in Kafka cluster in a same partition. The in-order delivery is still guaranteed.

[[/images/thread_pool.png]]

**Buffer queue**

To avoid the source being blocked while waiting for events to be published, we employ an in-memory bounded queue to buffer events emitted from the source. The source would append events to the buffer while the publisher is publishing the events. Once available, the publisher would drain the buffer and process the next batch of events. Sending events in batches will help producer to improve performance. The producer will attempt to group events together into fewer requests whenever multiple records are being sent to the same partition.

[[/images/buffer_queue.png]]

**Record transform**

Before publishing to Kafka, the event will be finally transformed into a Kafka record. Nomios can support 2 formats of record: the Capture-Data-Change record that will present before/after state of an entity, or Event store record that will present an event in Event-sourcing pattern. There are two different transform strategies that follow the Strategy pattern, and which strategy to apply will be chosen at runtime, based on several configurations. The result of transformation will be used to build Kafka ProducerRecord then be published by Kafka Producer.

[[/images/record_transform.png]]

**The consumer pool**

Nomios use an internal package named Consumer pool, to set up a pool of consumer (follow consumer-producer pattern). Number of consumers and size of buffer queue be configurable.  A partitioner will be used to route events to a buffer queue. Consumer runs in an individual thread and consumes events from one buffer queue. A consumer can do anything, but in this case, it runs a publisher to publish Nomios events.

```
public class NomiosConsumer extends AbstractConsumer<NomiosEvent> {
    private final Publisher publisher;
    private final AtomicReference<NomiosEvent> lastProcessedEvent = new AtomicReference<>();
 
    /**
     * Get the last consumed event.
     * @return {@link NomiosEvent}
     */
    public NomiosEvent getLastProcessedEvent() {
        return lastProcessedEvent.get();
    }
 
    @Override
    public void handle(List<NomiosEvent> messages) throws Exception {
        publisher.publish(messages);
        final NomiosEvent lastEvent = messages.get(messages.size() - 1);
        lastProcessedEvent.set(lastEvent);
    }
}
```

### 2.1.3. State manager
**State is the current replicate-status of Nomios with Mysql master (Nomios acts as a replica server). When Nomios restart or recover after a crash, Nomios use State as a checkpoint to continue stream events from this position.**

GTID is stand for Global transaction identifier, is a unique identifier created and associated with each transaction committed on the server of origin (source). This identifier is unique not only to the server on which it originated, but is unique across all servers in a given replication topology.

A GTID is represented as a pair of coordinates, separated by a colon character (:), as shown here:

```
GTID = source_id:transaction_id
```

The `source_id` is the  server_uuid of source server (Mysql master). The transaction_id is a sequence number determined by the order in which the transaction was committed on the source.

[[/images/gtid.png]]

A GTID set is a set comprising one or more single GTIDs or ranges of GTIDs. Each MySQL server maintains a list of an executed GTID, that can combine into a single GTID set. When the slave connects to the master, it sends the range of GTIDs that the slave has executed and committed. In response, the master sends all other transactions, i.e. those that the slave has not yet executed.

[[/images/gtid_2.png]]

[[/images/gtid_3.png]]

MysqlSource maintains an executed GTID set why reading events. When Source reaches an XID binlog event that informs the ending of a gtid, this gtid will be added to current GTID set of the Source, and produce a new GTID set. The new GTID set after that will be attached to the next coming Nomios event. When this event has been published, this GTID set also is committed as the new state of Nomios.

Because multiple publishers will publish events at the same time, that last state needs to be consensus between all publishers. Each publisher has its own last-processed event, and state of Nomios will always be the state of the earliest event in this list. This approach ensures that no events will be missing even if Nomios crashed and was stopped immediately, but it may publish some duplicate events. When we manual stop Hyperloop, Nomios will try to publish all queued events, then the last state at that point will also be committed and no event may be duplicated.

[[/images/state1.png]]

We don't need to commit new state every time publish an event, because we expect to process 10k~20k events per second, continuously committing checkpoint will be much overhead. Nomios use a scheduled thread to check for new state by scanning last-processed events from all publishers. This thread tries to pull a new state every second. When a new state is found, it commits this state to persistent storage, that can retrieve when Nomios is restarted. Kafka will be used as persistent storage (which will be explained in Kafka Connect section). The GTID set of state is used to determine which binlog position Mysql Source should start streaming.

[[/images/state2.png]]

## 2.2. Hyperloop
Hyperloop is a completed CDC flow: stream event → parse → serialize → publish. Hyperloop helps us to manage CDC flow as an instance, that we can configure, set up, start, monitor, and stop CDC by using Hyperloop API. When starts, hyperloop initiate all required threads and manages their state while running. When an error occurs, Hyperloop graceful shutdown the stream immediately to prevent out-of-order delivery. The Hyperloop interface:

```
public class Hyperloop {
    /**
     * Start hyperloop in a separate thread.
     */
    public void start() {}
 
    /**
     * Graceful shutdown hyperloop.
     */
    public void stop() {}
 
    /**
     * Check whether hyperloop is running or not
     */
    public boolean isRunning() {}
 
    public Hyperloop onError(Consumer<NomiosException> consumer) {}
}
```

###2.2.1. Start hyperloop
Before starting streaming events, Hyperloop starts a thread for State Manager, this thread uses a while loop to pull new state every second. Then Hyperloop set up the publisher consumer pool, by starting multiple threads to run a consumer in each thread. All publishers also create a Producer and create a connection to Kafka cluster, ready to publish events. When state manager and publisher consumer pool are ready, finally Hyperloop starts the Source. Binlog connector will make a connection to Mysql Master then the events stream begins.

[[/images/hyperloop1.png]]

### 2.2.2. Stop/terminate hyperloop
The stop action has more things to consider. For graceful shutdown flow, First, we need to stop the State manager scheduled thread. Second stop the Source, which means we don't receive any new events. Before closing the consumer pool, we should flush all remaining events in publisher event queue, this will take at most 2 seconds in normal conditions. If the flushing exceeds this timeout, just close the consumer pool immediately. The last step is final manual commit checkpoint, the state will collect from the latest event (not the earliest event) in all publishers, this will prevent duplicate events when restart.

[[/images/hyperloop2.png]]

If an error occurs, Hyperloop will stop all producers to prevent in-order delivery. On this case, final manual commit checkpoint will collect the earliest event.