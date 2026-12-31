import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.Future;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * One command of tests/interop.rs. Everything that it says is a line of JSON on stdout, and what it is told comes the
 * same way on stdin. Bytes are in hex, and null is null.
 */
public class Interop {
    static final ObjectMapper JSON = new ObjectMapper();

    static synchronized void say(Map<String, Object> line) throws Exception {
        line.put("at", System.currentTimeMillis());
        System.out.println(JSON.writeValueAsString(line));
        System.out.flush();
    }

    static Map<String, Object> event(String name) {
        Map<String, Object> line = new LinkedHashMap<>();
        line.put("e", name);
        return line;
    }

    static byte[] bytes(JsonNode node) {
        return node == null || node.isNull() ? null : HexFormat.of().parseHex(node.asText());
    }

    static String hex(byte[] bytes) {
        return bytes == null ? null : HexFormat.of().formatHex(bytes);
    }

    static Properties properties(String brokers, String[] settings, int from) {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", brokers);
        for (int i = from; i < settings.length; i++) {
            String[] pair = settings[i].split("=", 2);
            properties.put(pair[0], pair[1]);
        }
        return properties;
    }

    public static void main(String[] args) throws Exception {
        String brokers = args[1];
        switch (args[0]) {
            case "produce" -> produce(properties(brokers, args, 2));
            case "consume" -> consume(properties(brokers, args, 3), args[2]);
            case "member" -> member(properties(brokers, args, 3), args[2]);
            case "committed" -> committed(properties(brokers, args, 3), args[2]);
            case "commit" -> commit(properties(brokers, args, 2));
            default -> throw new IllegalArgumentException(args[0]);
        }
    }

    /**
     * Lines of stdin: a record with topic, partition, key, value, headers and timestamp, or {"txn": "begin"},
     * "commit" or "abort". At the end, one line for each record says where it is.
     */
    static void produce(Properties properties) throws Exception {
        boolean transactional = properties.containsKey("transactional.id");
        List<Future<RecordMetadata>> sent = new ArrayList<>();
        var serializer = new ByteArraySerializer();
        try (var producer = new KafkaProducer<>(properties, serializer, serializer)) {
            if (transactional) producer.initTransactions();
            var in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
            for (String text = in.readLine(); text != null; text = in.readLine()) {
                JsonNode line = JSON.readTree(text);
                if (line.has("txn")) {
                    switch (line.get("txn").asText()) {
                        case "begin" -> producer.beginTransaction();
                        case "commit" -> producer.commitTransaction();
                        case "abort" -> {
                            // As the others, which have sent everything when they abort.
                            producer.flush();
                            producer.abortTransaction();
                        }
                        default -> throw new IllegalArgumentException(text);
                    }
                    continue;
                }
                List<Header> headers = new ArrayList<>();
                for (JsonNode header : line.get("headers")) {
                    headers.add(new RecordHeader(header.get(0).asText(), bytes(header.get(1))));
                }
                Integer partition = line.get("partition").isNull() ? null : line.get("partition").asInt();
                Long timestamp = line.get("timestamp").isNull() ? null : line.get("timestamp").asLong();
                sent.add(producer.send(new ProducerRecord<>(line.get("topic").asText(), partition, timestamp,
                        bytes(line.get("key")), bytes(line.get("value")), headers)));
            }
            producer.flush();
        }
        for (var future : sent) {
            RecordMetadata at = future.get();
            var line = event("sent");
            line.put("p", at.partition());
            line.put("o", at.offset());
            say(line);
        }
    }

    static KafkaConsumer<byte[], byte[]> consumer(Properties properties) {
        var deserializer = new ByteArrayDeserializer();
        return new KafkaConsumer<>(properties, deserializer, deserializer);
    }

    static Map<String, Object> record(ConsumerRecord<byte[], byte[]> record) {
        var line = event("record");
        line.put("t", record.topic());
        line.put("p", record.partition());
        line.put("o", record.offset());
        line.put("timestamp", record.timestamp());
        line.put("append", record.timestampType().name.equals("LogAppendTime"));
        line.put("key", hex(record.key()));
        line.put("value", hex(record.value()));
        List<List<String>> headers = new ArrayList<>();
        for (Header header : record.headers()) {
            headers.add(Arrays.asList(header.key(), hex(header.value())));
        }
        line.put("headers", headers);
        return line;
    }

    /** Reads each "topic:partition:end" from the start until the position is at the end. */
    static void consume(Properties properties, String what) throws Exception {
        Map<TopicPartition, Long> ends = new LinkedHashMap<>();
        for (String part : what.split(",")) {
            String[] field = part.split(":");
            ends.put(new TopicPartition(field[0], Integer.parseInt(field[1])), Long.parseLong(field[2]));
        }
        try (var consumer = consumer(properties)) {
            consumer.assign(ends.keySet());
            consumer.seekToBeginning(ends.keySet());
            long deadline = System.currentTimeMillis() + 60_000;
            while (ends.entrySet().stream().anyMatch(e -> consumer.position(e.getKey()) < e.getValue())) {
                if (System.currentTimeMillis() > deadline) throw new IllegalStateException("no end in sight");
                for (var record : consumer.poll(Duration.ofMillis(100))) say(record(record));
            }
        }
    }

    static List<List<Object>> partitions(Collection<TopicPartition> partitions) {
        List<List<Object>> list = new ArrayList<>();
        for (var tp : partitions) list.add(Arrays.asList(tp.topic(), tp.partition()));
        return list;
    }

    static void rebalance(String name, Collection<TopicPartition> partitions) {
        try {
            var line = event(name);
            line.put("partitions", partitions(partitions));
            say(line);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /** A member of a group that commits after each poll, until stdin says "stop" or ends. */
    static void member(Properties properties, String topics) throws Exception {
        var stop = new java.util.concurrent.atomic.AtomicBoolean();
        var listen = new Thread(() -> {
            try {
                var in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
                for (String text = in.readLine(); text != null && !text.equals("stop"); text = in.readLine()) {}
            } catch (Exception ignored) {
                // The end of the input stops it as well.
            }
            stop.set(true);
        });
        listen.setDaemon(true);
        listen.start();
        try (var consumer = consumer(properties)) {
            consumer.subscribe(Arrays.asList(topics.split(",")), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> revoked) {
                    rebalance("revoked", revoked);
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> assigned) {
                    rebalance("assigned", assigned);
                }

                @Override
                public void onPartitionsLost(Collection<TopicPartition> lost) {
                    rebalance("lost", lost);
                }
            });
            while (!stop.get()) {
                ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofMillis(100));
                if (records.isEmpty()) continue;
                for (var record : records) {
                    var line = event("record");
                    line.put("t", record.topic());
                    line.put("p", record.partition());
                    line.put("o", record.offset());
                    say(line);
                }
                try {
                    consumer.commitSync();
                    for (var tp : records.partitions()) {
                        var line = event("committed");
                        line.put("t", tp.topic());
                        line.put("p", tp.partition());
                        line.put("o", consumer.position(tp));
                        say(line);
                    }
                } catch (org.apache.kafka.common.errors.RebalanceInProgressException
                        | org.apache.kafka.clients.consumer.CommitFailedException e) {
                    var line = event("commit-failed");
                    line.put("m", e.toString());
                    say(line);
                }
            }
        }
        say(event("closed"));
    }

    /** What the group has committed for each "topic:partition". */
    static void committed(Properties properties, String what) throws Exception {
        var partitions = new java.util.LinkedHashSet<TopicPartition>();
        for (String part : what.split(",")) {
            String[] field = part.split(":");
            partitions.add(new TopicPartition(field[0], Integer.parseInt(field[1])));
        }
        try (var consumer = consumer(properties)) {
            var committed = consumer.committed(partitions);
            for (var tp : partitions) {
                var line = event("offset");
                OffsetAndMetadata offset = committed.get(tp);
                line.put("t", tp.topic());
                line.put("p", tp.partition());
                line.put("o", offset == null ? null : offset.offset());
                line.put("epoch", offset == null ? null : offset.leaderEpoch().orElse(null));
                line.put("metadata", offset == null ? null : offset.metadata());
                say(line);
            }
        }
    }

    /** Lines of stdin with topic, partition, offset, epoch and metadata, committed for a group without members. */
    static void commit(Properties properties) throws Exception {
        Map<TopicPartition, OffsetAndMetadata> offsets = new LinkedHashMap<>();
        var in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        for (String text = in.readLine(); text != null; text = in.readLine()) {
            JsonNode line = JSON.readTree(text);
            Optional<Integer> epoch = line.get("epoch").isNull() ? Optional.empty() : Optional.of(line.get("epoch").asInt());
            offsets.put(new TopicPartition(line.get("t").asText(), line.get("p").asInt()),
                    new OffsetAndMetadata(line.get("o").asLong(), epoch, line.get("metadata").asText()));
        }
        try (var consumer = consumer(properties)) {
            consumer.commitSync(offsets);
        }
    }
}
