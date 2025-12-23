import math
from pyflink.common import Types, Row
from pyflink.datastream import StreamExecutionEnvironment, RuntimeContext
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.datastream.connectors.kafka import KafkaSource
from pyflink.datastream.formats.json import JsonRowDeserializationSchema
from pyflink.common.watermark_strategy import WatermarkStrategy

# 1. Set up environment
env = StreamExecutionEnvironment.get_execution_environment()
env.set_parallelism(1)

# 2. Define schema
schema = Types.ROW_NAMED(
    ["user_id", "latitude", "longitude", "amount", "timestamp", "location", "merchant", "txn_type"],
    [Types.STRING(), Types.DOUBLE(), Types.DOUBLE(), Types.DOUBLE(), Types.LONG(),
     Types.STRING(), Types.STRING(), Types.STRING()]
)

# 3. Create Kafka source
kafka_source = KafkaSource.builder() \
    .set_bootstrap_servers("Your IPV4:9092") \
    .set_topics("fraud-det") \
    .set_group_id("flink-group") \
    .set_value_only_deserializer(JsonRowDeserializationSchema.builder().type_info(schema).build()) \
    .build()

xyz = WatermarkStrategy.no_watermarks()
stream = env.from_source(source=kafka_source, watermark_strategy=xyz, source_name="Kafka Source")

# 4. Key by user_id
keyed_stream = stream.key_by(lambda row: row.user_id)


# 5. Haversine distance function
def haversine_dist(lat1, lon1, lat2, lon2):
    R = 6371.0
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = math.sin(dlat / 2) ** 2 + math.cos(math.radians(lat1)) * \
        math.cos(math.radians(lat2)) * math.sin(dlon / 2) ** 2
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    return R * c


# 6. Sudden location jump detector
class SuddenLocationJumpDetector(KeyedProcessFunction):

    def open(self, runtime_context: RuntimeContext):
        self.last_lat = runtime_context.get_state(
            ValueStateDescriptor("last_lat", Types.DOUBLE()))
        self.last_lon = runtime_context.get_state(
            ValueStateDescriptor("last_lon", Types.DOUBLE()))
        self.last_ts = runtime_context.get_state(
            ValueStateDescriptor("last_ts", Types.LONG()))

    def process_element(self, value, ctx: 'KeyedProcessFunction.Context'):
        prev_lat = self.last_lat.value()
        prev_lon = self.last_lon.value()

        if prev_lat is not None and prev_lon is not None:
            dist = haversine_dist(prev_lat, prev_lon, value.latitude, value.longitude)
            if dist > 500.0:
                yield Row(value.user_id, "SuddenLocationJump", value.timestamp)

        self.last_lat.update(value.latitude)
        self.last_lon.update(value.longitude)
        self.last_ts.update(value.timestamp)


# 7. High amount spike detector
class HighAmountSpikeDetector(KeyedProcessFunction):

    def open(self, runtime_context: RuntimeContext):
        self.last_amount = runtime_context.get_state(
            ValueStateDescriptor("last_amount", Types.DOUBLE()))

    def process_element(self, value, ctx: 'KeyedProcessFunction.Context'):
        prev_amount = self.last_amount.value()

        if prev_amount is not None:
            if value.amount > 3 * prev_amount or value.amount > 10000:
                yield Row(value.user_id, "HighAmountSpike", value.timestamp)

        self.last_amount.update(value.amount)


# 8. Create alert schema
alert_schema = Types.ROW_NAMED(
    ["user_id", "alert_type", "event_time"],
    [Types.STRING(), Types.STRING(), Types.LONG()]
)

# 9. Process alerts
sudden_jump_alerts = keyed_stream.process(SuddenLocationJumpDetector(), output_type=alert_schema)
amount_spike_alerts = keyed_stream.process(HighAmountSpikeDetector(), output_type=alert_schema)

# 10. Merge and print alerts
alert_stream = sudden_jump_alerts.union(amount_spike_alerts)
alert_stream.print()

# 11. Execute Environment
env.execute("Fraud Detection Job")
