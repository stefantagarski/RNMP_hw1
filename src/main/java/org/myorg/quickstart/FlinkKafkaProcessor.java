package org.myorg.quickstart;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

import java.util.Objects;

public class FlinkKafkaProcessor {

    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final long WINDOW_SIZE_MS = 10000; // 10 seconds

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Kafka source
        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(BOOTSTRAP_SERVERS)
                .setTopics("sensors")
                .setGroupId("flink-consumer-group")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        // Parse sensor data
        DataStream<SensorData> sensorStream = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Source")
                .map(new JsonParserFunction())
                .filter(Objects::nonNull);

        DataStream<Result1> result1Stream = sensorStream
                .rebalance()
                .keyBy(SensorData::getKey)
                .window(TumblingProcessingTimeWindows.of(Time.milliseconds(WINDOW_SIZE_MS)))
                .aggregate(new CountAggregator(), new Result1WindowProcessor());

        result1Stream.print("Result1");
        result1Stream
                .map(new Result1ToJsonFunction())
                .sinkTo(createKafkaSink("result1"));

        DataStream<Result2> result2Stream = sensorStream
                .rebalance()
                .keyBy(SensorData::getKey)
                .window(TumblingProcessingTimeWindows.of(Time.milliseconds(WINDOW_SIZE_MS)))
                .aggregate(new StatisticsAggregator(), new Result2WindowProcessor());

        result2Stream.print("Result2");
        result2Stream
                .map(new Result2ToJsonFunction())
                .sinkTo(createKafkaSink("result2"));

        env.execute("Flink Kafka Sensor Data Processor");
    }

    public static class JsonParserFunction implements MapFunction<String, SensorData> {
        private transient ObjectMapper mapper;

        private ObjectMapper getMapper() {
            if (mapper == null) {
                mapper = new ObjectMapper();
            }
            return mapper;
        }

        @Override
        public SensorData map(String json) throws Exception {
            try {
                return getMapper().readValue(json, SensorData.class);
            } catch (Exception e) {
                System.err.println("Error parsing JSON: " + json);
                e.printStackTrace();
                return null;
            }
        }
    }

    public static class Result1ToJsonFunction implements MapFunction<Result1, String> {
        private transient ObjectMapper mapper;

        private ObjectMapper getMapper() {
            if (mapper == null) {
                mapper = new ObjectMapper();
            }
            return mapper;
        }

        @Override
        public String map(Result1 result) throws Exception {
            return getMapper().writeValueAsString(result);
        }
    }

    public static class Result2ToJsonFunction implements MapFunction<Result2, String> {
        private transient ObjectMapper mapper;

        private ObjectMapper getMapper() {
            if (mapper == null) {
                mapper = new ObjectMapper();
            }
            return mapper;
        }

        @Override
        public String map(Result2 result) throws Exception {
            return getMapper().writeValueAsString(result);
        }
    }

    private static KafkaSink<String> createKafkaSink(String topic) {
        return KafkaSink.<String>builder()
                .setBootstrapServers(BOOTSTRAP_SERVERS)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(topic)
                                .setValueSerializationSchema(new SimpleStringSchema())
                                .build()
                )
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
    }
}