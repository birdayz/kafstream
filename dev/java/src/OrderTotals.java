import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import java.io.File;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.atomic.LongAdder;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import shop.v1.Shop.*;

/** The same topology as `orders run`, in Kafka Streams. */
public class OrderTotals {
    static <T extends Message> Serde<T> proto(Parser<T> parser) {
        return Serdes.serdeFrom((t, m) -> m == null ? null : m.toByteArray(), (t, b) -> {
            try {
                return b == null ? null : parser.parseFrom(b);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
    }

    public static void main(String[] args) throws Exception {
        String topic = args[0], output = args[1], app = args[2], stateDir = args[3];
        long cacheBytes = Long.parseLong(args[4]) << 20;
        int commitMs = Integer.parseInt(args[5]);
        String brokers = System.getenv("KAFKA_BROKERS");

        Properties p = new Properties();
        p.put(StreamsConfig.APPLICATION_ID_CONFIG, app);
        p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        p.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        p.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 4);
        p.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, commitMs);
        p.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, cacheBytes);
        p.put(StreamsConfig.STATE_DIR_CONFIG, stateDir);
        p.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 1);
        p.put(StreamsConfig.producerPrefix(ProducerConfig.COMPRESSION_TYPE_CONFIG), "lz4");
        // Larger batches than the defaults, which are meant for low latency.
        p.put(StreamsConfig.producerPrefix(ProducerConfig.BATCH_SIZE_CONFIG), 512 << 10);
        p.put(StreamsConfig.producerPrefix(ProducerConfig.BUFFER_MEMORY_CONFIG), 128 << 20);
        p.put(StreamsConfig.consumerPrefix(ConsumerConfig.MAX_POLL_RECORDS_CONFIG), Integer.getInteger("poll", 1000));
        p.put(StreamsConfig.consumerPrefix(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG), "earliest");

        LongAdder input = new LongAdder();
        StreamsBuilder b = new StreamsBuilder();
        b.stream(topic, Consumed.with(Serdes.String(), proto(Order.parser())))
            .filter((k, o) -> { input.increment(); return o.getStatus() == Status.STATUS_PAID; })
            .groupByKey()
            .aggregate(Totals::getDefaultInstance, (k, o, t) -> t.toBuilder()
                    .setOrders(t.getOrders() + 1)
                    .setAmountCents(t.getAmountCents() + o.getAmountCents())
                    .setLargestCents(Math.max(t.getLargestCents(), o.getAmountCents()))
                    .setLastOrderMs(o.getCreatedMs())
                    .setLastItem(o.getItem())
                    .build(),
                Materialized.<String, Totals, org.apache.kafka.streams.state.KeyValueStore<org.apache.kafka.common.utils.Bytes, byte[]>>as("customers")
                    .withKeySerde(Serdes.String()).withValueSerde(proto(Totals.parser())))
            .toStream()
            .to(output, Produced.with(Serdes.String(), proto(Totals.parser())));

        try (Admin admin = Admin.create(Map.of("bootstrap.servers", brokers))) {
            int partitions = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic).partitions().size();
            try {
                admin.createTopics(List.of(new NewTopic(output, partitions, (short) 1))).all().get();
            } catch (Exception e) { /* exists */ }
            Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
            for (int i = 0; i < partitions; i++) latest.put(new TopicPartition(topic, i), OffsetSpec.latest());
            var ends = admin.listOffsets(latest).all().get();

            KafkaStreams streams = new KafkaStreams(b.build(), p);
            streams.setUncaughtExceptionHandler(e -> {
                e.printStackTrace();
                return org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
            });
            long started = System.nanoTime();
            streams.start();
            Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
            double running = 0, first = 0;
            while (true) {
                Thread.sleep(50);
                double now = (System.nanoTime() - started) / 1e9;
                if (running == 0 && streams.state() == KafkaStreams.State.RUNNING) running = now;
                if (first == 0 && input.sum() > 0) first = now;
                var committed = admin.listConsumerGroupOffsets(app).partitionsToOffsetAndMetadata().get();
                boolean done = ends.entrySet().stream().allMatch(e -> {
                    var c = committed.get(e.getKey());
                    return e.getValue().offset() == 0 || c != null && c.offset() >= e.getValue().offset();
                });
                if (done) break;
            }
            double secs = (System.nanoTime() - started) / 1e9;
            streams.close();
            var os = (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
            double cpu = os.getProcessCpuTime() / 1e9;
            long n = Math.max(1, input.sum());
            String rss = Files.readAllLines(Path.of("/proc/self/status")).stream()
                .filter(l -> l.startsWith("VmHWM")).findFirst().orElse("").replaceAll("[^0-9]", "");
            System.out.printf("input              %d records in %.1f s, %.2f M/s%n", n, secs, n / secs / 1e6);
            System.out.printf("cpu                %.1f s, %.0f ns per record%n", cpu, cpu * 1e9 / n);
            System.out.printf("memory             %d MiB peak%n", Long.parseLong(rss) / 1024);
            System.out.printf("running after      %.1f s, first record after %.1f s%n", running, first);
        }
        System.exit(0);
    }
}
