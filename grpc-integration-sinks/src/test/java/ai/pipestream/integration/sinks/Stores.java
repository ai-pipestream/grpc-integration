package ai.pipestream.integration.sinks;

import ai.pipestream.integration.sinks.v1.KafkaSinkSettings;
import ai.pipestream.integration.sinks.v1.S3SinkSecrets;
import ai.pipestream.integration.sinks.v1.S3SinkSettings;
import com.google.protobuf.Any;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * The S3 store and the Kafka broker of {@code compose/stores.yml}, on the ports its variables name, and what the
 * tests read from them.
 */
final class Stores {

    /** Set to {@code true} by the {@code storesTest} task; the tests that need the stores run only then. */
    static final String ENABLED = "stores.test";

    /** Largest record the topics of the tests take. */
    static final int MAX_RECORD_BYTES = 90 << 20;

    private static final String KEY_ID = "stores-test";
    private static final String SECRET = "stores-test-secret";
    private static final String REGION = "us-east-1";

    private Stores() {
    }

    private static int port(String variable, int unset) {
        String value = System.getenv(variable);
        return value == null || value.isBlank() ? unset : Integer.parseInt(value);
    }

    static String s3Endpoint() {
        return "http://localhost:" + port("STORES_S3_PORT", 9000);
    }

    static String kafka() {
        return "localhost:" + port("STORES_KAFKA_PORT", 9092);
    }

    /** The listener that asks for SASL/PLAIN. */
    static String kafkaSasl() {
        return "localhost:" + port("STORES_KAFKA_SASL_PORT", 9094);
    }

    /** A name no other test uses. */
    static String unique(String name) {
        return name + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    static S3Client s3() {
        return S3Client.builder().endpointOverride(URI.create(s3Endpoint())).region(Region.of(REGION))
                .forcePathStyle(true).credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(KEY_ID, SECRET))).build();
    }

    static S3SinkSettings s3Settings(String bucket) {
        return S3SinkSettings.newBuilder().setBucket(bucket).setPrefix("exports").setRegion(REGION)
                .setEndpoint(s3Endpoint()).setPathStyle(true).build();
    }

    static S3SinkSecrets s3Secrets() {
        return S3SinkSecrets.newBuilder().setAccessKeyId(KEY_ID).setSecretAccessKey(SECRET).build();
    }

    static Any packedS3Secrets() {
        return Any.pack(s3Secrets());
    }

    static KafkaSinkSettings kafkaSettings(String topic) {
        return KafkaSinkSettings.newBuilder().setBootstrapServers(kafka()).setTopic(topic).build();
    }

    static Admin admin() {
        return Admin.create(Map.of("bootstrap.servers", kafka()));
    }

    /** Makes a topic that takes records of up to {@link #MAX_RECORD_BYTES}. */
    static void createTopic(String topic, int partitions) throws Exception {
        try (Admin admin = admin()) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1).configs(
                    Map.of("max.message.bytes", String.valueOf(MAX_RECORD_BYTES))))).all().get(30, TimeUnit.SECONDS);
        }
    }

    /** Every record of a topic, partition after partition, each in the order of its offsets. */
    static List<ConsumerRecord<String, byte[]>> records(String topic) {
        List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(Map.of("bootstrap.servers", kafka(),
                "isolation.level", "read_committed"), new StringDeserializer(), new ByteArrayDeserializer())) {
            for (PartitionInfo partition : consumer.partitionsFor(topic)) {
                TopicPartition from = new TopicPartition(topic, partition.partition());
                consumer.assign(List.of(from));
                consumer.seekToBeginning(List.of(from));
                long end = consumer.endOffsets(List.of(from)).get(from);
                while (consumer.position(from) < end) {
                    consumer.poll(Duration.ofSeconds(1)).forEach(records::add);
                }
            }
        }
        return records;
    }

    /** Runs {@code docker compose} on the stack that {@code scripts/stores-test.sh} started. */
    static void compose(String... arguments) throws IOException, InterruptedException {
        List<String> command = new ArrayList<>(List.of("docker", "compose"));
        command.addAll(List.of(arguments));
        Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
        process.getOutputStream().close();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        int status = process.waitFor();
        if (status != 0) {
            throw new IOException(String.join(" ", command) + " ended with " + status + ": " + output);
        }
    }
}
