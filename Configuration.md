# MySQL Source Configuration
```java
public class MysqlSourceConfig implements ConfigProvider {
    public static final ConfigField<String> HOST_NAME = StringConfigField.builder()
            .key("mysql.host_name")
            .name("Mysql host name")
            .description("The hostname to create connection to the database.")
            .isRequired(true)
            .build();

    public static final ConfigField<Integer> PORT = IntConfigField.builder()
            .key("mysql.port")
            .name("Mysql port")
            .description("The port to create connection to the database.")
            .isRequired(false)
            .defaultValue(3306)
            .build();

    public static final ConfigField<String> DATABASE_NAME = StringConfigField.builder()
            .key("mysql.database")
            .name("Mysql database name")
            .description("The database name to stream events.")
            .isRequired(true)
            .build();

    public static final ConfigField<String> USERNAME = StringConfigField.builder()
            .key("mysql.username")
            .name("Mysql username")
            .description("The username to create connection to the database.")
            .isRequired(true)
            .build();

    public static final ConfigField<String> PASSWORD = StringConfigField.builder()
            .key("mysql.password")
            .name("Mysql password")
            .description("The password to create connection to the database.")
            .isRequired(true)
            .build();

    public static final ConfigField<Integer> SERVER_ID = IntConfigField.builder()
            .key("mysql.server.id")
            .name("Mysql server ID")
            .description("A numeric ID (in the range from 1 to 2^32 - 1) of this database client, which must be unique " +
                    "across all currently-running database processes in the MySQL cluster. " +
                    "This connector joins the MySQL database cluster a simplified slave (with this unique ID) so it can read the binlog.")
            .isRequired(true)
            .build();

    public static final ConfigField<Integer> KEEP_ALIVE_INTERVAL = IntConfigField.builder()
            .key("mysql.keep_alive_interval")
            .name("Mysql connection keep-alive interval")
            .description("An interval in milliseconds that Nomios should auto retry connection when lost, 1 minute by default.")
            .defaultValue(60000) // 1 minutes
            .build();

    public static final ConfigField<BinlogPosition> BINLOG_DEFAULT_POSITION = EnumConfigField.<BinlogPosition>builder()
            .key("mysql.binlog_default_position")
            .name("Mysql binlog default position")
            .enumType(BinlogPosition.class)
            .description("Default binlog position for first time running with given source.")
            .isRequired(false)
            .defaultValue(BinlogPosition.LATEST)
            .build();

    public static final ConfigField<String> TABLE_INCLUDE_LIST = StringConfigField.builder()
            .key("mysql.table_include_list")
            .name("Table include list")
            .description("List of table to stream events.")
            .isRequired(false)
            .build();

    @Override
    public List<ConfigField<?>> provide() {
        return List.of(HOST_NAME, PORT, DATABASE_NAME, USERNAME, PASSWORD, SERVER_ID, KEEP_ALIVE_INTERVAL, BINLOG_DEFAULT_POSITION, TABLE_INCLUDE_LIST);
    }

    public enum BinlogPosition implements EnumeratedValue {
        EARLIEST("earliest"),
        LATEST("latest");

        private final String value;

        BinlogPosition(String value) {
            this.value = value;
        }

        @JsonValue
        @Override
        public String value() {
            return this.value;
        }
    }
}
```
# Kafka Configuration
```java
public class KafkaConfig implements ConfigProvider {
    public static final ConfigField<String> BROKERS = StringConfigField.builder()
            .key("kafka.brokers")
            .name("Kafka brokers")
            .description("The kafka broker list to connect.")
            .isRequired(true)
            .build();

    public static final ConfigField<Integer> DELIVERY_TIMEOUT_MS = IntConfigField.builder()
            .key("kafka.delivery.timeout.ms")
            .name("Kafka delivery timeout (ms)")
            .description("An upper bound on the time to report success or failure after a call to send() returns. " +
                    "This limits the total time that a record will be delayed prior to sending, the time to await acknowledgement " +
                    "from the broker (if expected), and the time allowed for retryable send failures.")
            .isRequired(false)
            .defaultValue(120000) // 2 minutes
            .build();

    public static final ConfigField<Integer> REQUEST_TIMEOUT_MS = IntConfigField.builder()
            .key("kafka.request.timeout.ms")
            .name("Kafka request timeout (ms)")
            .description("The maximum amount of time the client will wait for the response of a request.")
            .isRequired(false)
            .defaultValue(30000) // 30 seconds
            .build();

    public static final ConfigField<Integer> MAX_BLOCK_MS = IntConfigField.builder()
            .key("kafka.max.block.ms")
            .name("Kafka max block (ms)")
            .description("This timeout bounds the total time waiting for both metadata fetch and buffer allocation.")
            .isRequired(false)
            .defaultValue(60000) // 1 minute
            .build();

    public static final ConfigField<Integer> BATCH_SIZE = IntConfigField.builder()
            .key("kafka.batch.size")
            .name("Kafka batch size (bytes)")
            .description("The producer will attempt to batch records together into fewer requests whenever multiple records are being sent to the same partition. " +
                    "This setting gives the upper bound of the batch size to be sent.")
            .isRequired(false)
            .defaultValue(16384)
            .build();

    public static final ConfigField<Integer> MAX_REQUEST_SIZE = IntConfigField.builder()
            .key("kafka.max.request.size")
            .name("Kafka max request size (bytes)")
            .description("The maximum size of a request in bytes.")
            .isRequired(false)
            .defaultValue(1048576)
            .build();

    public static final ConfigField<String> TOPIC_TEMPLATE = StringConfigField.builder()
            .key("kafka.topic_template")
            .name("Kafka topic template")
            .description("The template to generate Kafka topic, can be custom for each record.\n" +
                    "Supported tags: `dbname`, `tablename`")
            .isRequired(false)
            .defaultValue("nomios.${dbname}.${tablename}")
            .validator(new RegexValidator("[a-z0-9-_\\.\\$\\{\\}]+", "Kafka topic allows only alphanumeric characters, periods (.), underscores (_), and hyphens (-)."))
            .build();

    @Override
    public List<ConfigField<?>> provide() {
        return List.of(BROKERS, DELIVERY_TIMEOUT_MS, REQUEST_TIMEOUT_MS, MAX_BLOCK_MS, BATCH_SIZE, MAX_REQUEST_SIZE, TOPIC_TEMPLATE);
    }
}
```
# Pool Configuration
```java
public class PoolConfig implements ConfigProvider {
    public static final ConfigField<Integer> BUFFER_SIZE = IntConfigField.builder()
            .key("pool.buffer_size")
            .name("Buffer size")
            .description("Buffer size is maximum size each queue of consumer pool can hold.")
            .isRequired(false)
            .defaultValue(1000)
            .build();

    public static final ConfigField<Integer> POOL_SIZE = IntConfigField.builder()
            .key("pool.pool_size")
            .name("Pool size")
            .description("Pool size is number of publisher consumer.")
            .isRequired(false)
            .defaultValue(1)
            .build();

    @Override
    public List<ConfigField<?>> provide() {
        return List.of(BUFFER_SIZE, POOL_SIZE);
    }
}
```
# Record transform configuration
```java
public class TransformConfig implements ConfigProvider {
    public static final ConfigField<Boolean> EVENT_STORE_ENABLE = BooleanConfigField.builder()
            .key("transform.event_store.enable")
            .name("Transform event store enable")
            .description("")
            .isRequired(false)
            .defaultValue(false)
            .build();

    public static final ConfigField<String> EVENT_STORE_KEY_FIELD = StringConfigField.builder()
            .key("transform.event_store.key_field")
            .name("Event store key field")
            .description("Field will be used as key")
            .dependsOn(EVENT_STORE_ENABLE, true)
            .build();

    public static final ConfigField<String> EVENT_STORE_TOPIC_FIELD = StringConfigField.builder()
            .key("transform.event_store.topic_field")
            .name("Event store topic field")
            .description("Field will be used as topic routing. " +
                    "Could use direct field name or a template, eg: '${field_name}_test'")
            .dependsOn(EVENT_STORE_ENABLE, true)
            .build();

    public static final ConfigField<String> EVENT_STORE_JSON_FIELDS = StringConfigField.builder()
            .key("transform.event_store.json_fields")
            .name("Event store json fields")
            .description("Json fields that should be deserialize in record value.")
            .dependsOn(EVENT_STORE_ENABLE, true)
            .build();

    public static final ConfigField<Boolean> EVENT_STORE_DROP_INVALID_JSON = BooleanConfigField.builder()
            .key("transform.event_store.drop_invalid_json")
            .name("Event store drop invalid json")
            .description("Set false to throw an exception when Json fields is invalid")
            .isRequired(false)
            .defaultValue(true)
            .build();

    public static final ConfigField<String> EVENT_STORE_MAPPING_FIELDS = StringConfigField.builder()
            .key("transform.event_store.mapping_fields")
            .name("Event store mapping fields")
            .description("Mapping fields from record value to build a json structure. Format: dest_field:origin_field,dest_field:origin_field")
            .dependsOn(EVENT_STORE_ENABLE, true)
            .build();

    public static final ConfigField<String> EVENT_STORE_TABLE_INCLUDE_LIST = StringConfigField.builder()
            .key("transform.event_store.table_include_list")
            .name("Transform event store table include list")
            .description("List of table to transform as event store.")
            .dependsOn(EVENT_STORE_ENABLE, true)
            .build();

    public static final ConfigField<DatetimeFormat> DATETIME_FORMAT = EnumConfigField.<DatetimeFormat>builder()
            .key("transform.datetime_format")
            .name("Datetime transform format")
            .enumType(DatetimeFormat.class)
            .description("Datetime transform format, Can be 'timestamp' or 'string'.")
            .isRequired(false)
            .defaultValue(DatetimeFormat.TIMESTAMP)
            .build();

    public static final ConfigField<String> TIMEZONE = StringConfigField.builder()
            .key("transform.timezone")
            .name("Datetime transform timezone")
            .description("Datetime transform timezone.")
            .dependsOn(DATETIME_FORMAT, DatetimeFormat.STRING)
            .defaultValue(TimeZone.getDefault().toString())
            .build();

    @Override
    public List<ConfigField<?>> provide() {
        return List.of(EVENT_STORE_ENABLE, EVENT_STORE_KEY_FIELD, EVENT_STORE_TOPIC_FIELD,
                EVENT_STORE_JSON_FIELDS, EVENT_STORE_DROP_INVALID_JSON, EVENT_STORE_MAPPING_FIELDS,
                EVENT_STORE_TABLE_INCLUDE_LIST, DATETIME_FORMAT, TIMEZONE);
    }

    public enum DatetimeFormat implements EnumeratedValue {
        STRING("string"),
        TIMESTAMP("timestamp");

        private final String value;

        DatetimeFormat(String value) {
            this.value = value;
        }

        @JsonValue
        @Override
        public String value() {
            return this.value;
        }
    }
}
```