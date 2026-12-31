package ai.pipestream.integration.sinks;

import static ai.pipestream.integration.sinks.SinkTestSupport.change;
import static ai.pipestream.integration.sinks.SinkTestSupport.ref;
import static ai.pipestream.integration.sinks.SinkTestSupport.request;
import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.sinks.v1.KafkaSinkSecrets;
import ai.pipestream.integration.sinks.v1.KafkaSinkSettings;
import ai.pipestream.integration.sinks.v1.SinkRecord;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliverResponse;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.BytesValue;
import io.grpc.Status;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourceType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/** The Kafka sink against the broker of {@code compose/stores.yml}. */
@EnabledIfSystemProperty(named = Stores.ENABLED, matches = "true")
class KafkaStoreIT {

    private static final ChangeOperation UPSERT = ChangeOperation.CHANGE_OPERATION_UPSERT;
    private static final int PARTITIONS = 4;

    private final String topic = Stores.unique("stores");
    /** Settings that give up on a broker that does not answer after two seconds. */
    private final KafkaSinkSettings settings = Stores.kafkaSettings(topic).toBuilder()
            .putProperties("max.block.ms", "2000").build();
    private SinkTestSupport sink;

    @BeforeEach
    void start() throws Exception {
        Stores.createTopic(topic, PARTITIONS);
        sink = new SinkTestSupport(new KafkaSink());
    }

    @AfterEach
    void stop() {
        sink.close();
    }

    private static Change sized(String id, int bytes) {
        byte[] payload = new byte[bytes];
        new Random(bytes).nextBytes(payload);
        Change change = change(UPSERT, ref("page", id), 1);
        return change.toBuilder().setEntity(change.getEntity().toBuilder()
                .setPayload(Any.pack(BytesValue.of(ByteString.copyFrom(payload))))).build();
    }

    private static String receipt(ConsumerRecord<String, byte[]> record) {
        return record.topic() + "/" + record.partition() + "@" + record.offset();
    }

    @Test
    void anEntitysChangesAreInOrderOnOnePartitionAtTheirReceipts() throws Exception {
        List<String> receipts = new ArrayList<>();
        for (int version = 1; version <= 3; version++) {
            List<DeliverRequest> round = new ArrayList<>();
            for (int page = 0; page < 40; page++) {
                round.add(request("P" + page, settings, change(version == 3
                        ? ChangeOperation.CHANGE_OPERATION_DELETE : UPSERT, ref("page", "P" + page), version)));
            }
            for (DeliverResponse answer : sink.deliver(round.toArray(DeliverRequest[]::new))) {
                assertThat(answer.hasAck()).as(answer.toString()).isTrue();
                receipts.add(answer.getAck().getReceipt());
            }
        }

        List<ConsumerRecord<String, byte[]>> records = Stores.records(topic);

        assertThat(records).extracting(KafkaStoreIT::receipt).containsExactlyInAnyOrderElementsOf(receipts);
        assertThat(records).extracting(ConsumerRecord::partition).contains(0, 1, 2, 3);
        Map<String, List<ConsumerRecord<String, byte[]>>> byKey = records.stream()
                .collect(Collectors.groupingBy(ConsumerRecord::key));
        assertThat(byKey).hasSize(40).containsKey("fake:conn-1:page:P7");
        for (List<ConsumerRecord<String, byte[]>> changes : byKey.values()) {
            assertThat(changes).extracting(ConsumerRecord::partition).containsOnly(changes.getFirst().partition());
            assertThat(changes).extracting(record -> SinkRecord.parseFrom(record.value()).getChange()
                    .getRowVersion()).containsExactly(1L, 2L, 3L);
        }
    }

    /** The first requests to a partition that is still being made fail and are sent again. */
    @Test
    void topicsThatWereJustMadeTakeEveryRecord() throws Exception {
        for (int i = 0; i < 40; i++) {
            String fresh = Stores.unique("fresh");
            Stores.createTopic(fresh, PARTITIONS);
            KafkaSinkSettings quick = settings.toBuilder().setTopic(fresh).putProperties("delivery.timeout.ms", "5000")
                    .putProperties("request.timeout.ms", "4000").build();
            List<DeliverRequest> round = new ArrayList<>();
            for (int page = 0; page < 40; page++) {
                round.add(request("P" + page, quick, change(UPSERT, ref("page", "P" + page), 1)));
            }
            assertThat(sink.deliver(round.toArray(DeliverRequest[]::new))).hasSize(40)
                    .allSatisfy(answer -> assertThat(answer.hasAck()).as(answer.toString()).isTrue());
        }
    }

    @Test
    void everyCompressionArrivesAsSent() throws Exception {
        List<Change> sent = new ArrayList<>();
        for (String type : List.of("none", "gzip", "snappy", "lz4", "zstd")) {
            Change change = sized(type, 300_000);
            sent.add(change);
            DeliverResponse answer = sink.deliver(request(type, settings.toBuilder()
                    .putProperties("compression.type", type).build(), change)).getFirst();
            assertThat(answer.hasAck()).as(answer.toString()).isTrue();
        }

        assertThat(Stores.records(topic)).extracting(record -> SinkRecord.parseFrom(record.value()).getChange())
                .containsExactlyInAnyOrderElementsOf(sent);
    }

    @Test
    void theTopicDecidesHowLargeARecordMayBe() throws Exception {
        Change large = sized("large", 3 << 20);
        Change larger = sized("larger", 40 << 20);
        for (Change change : List.of(large, larger)) {
            DeliverResponse answer = sink.deliver(request("d", settings, change)).getFirst();
            assertThat(answer.hasAck()).as(answer.toString()).isTrue();
        }
        assertThat(Stores.records(topic)).extracting(record -> SinkRecord.parseFrom(record.value()).getChange()
                .equals(record.key().endsWith(":large") ? large : larger)).containsExactly(true, true);

        String small = Stores.unique("small");
        try (Admin admin = Stores.admin()) {
            admin.createTopics(List.of(new NewTopic(small, 1, (short) 1))).all().get(30, TimeUnit.SECONDS);
        }
        assertThat(refused(request("d", settings, sized("over", 95 << 20))))
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(refused(request("d", settings.toBuilder().setTopic(small).build(), large)))
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
    }

    private Status.Code refused(DeliverRequest delivery) throws Exception {
        DeliverResponse answer = sink.deliver(delivery).getFirst();
        assertThat(answer.hasError()).as(answer.toString()).isTrue();
        assertThat(answer.getError().getMessage()).doesNotContain("writer-secret");
        return Status.fromCodeValue(answer.getError().getCode()).getCode();
    }

    private KafkaSinkSettings sasl() {
        return settings.toBuilder().setBootstrapServers(Stores.kafkaSasl())
                .putProperties("security.protocol", "SASL_PLAINTEXT").putProperties("sasl.mechanism", "PLAIN").build();
    }

    private static DeliverRequest as(String user, String password, DeliverRequest delivery) {
        return delivery.toBuilder().setSecrets(Any.pack(KafkaSinkSecrets.newBuilder().putProperties(
                "sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\""
                        + user + "\" password=\"" + password + "\";").build())).build();
    }

    @Test
    void aUserWritesOnceItsPasswordAndItsAclAreRight() throws Exception {
        DeliverRequest delivery = request("d", sasl(), change(UPSERT, ref("page", "P1"), 1));

        assertThat(refused(as("writer", "wrong", delivery))).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(refused(as("stranger", "stranger-secret", delivery))).isEqualTo(Status.Code.UNAVAILABLE);

        DeliverRequest right = as("writer", "writer-secret", delivery);
        assertThat(refused(right)).isEqualTo(Status.Code.UNAVAILABLE);
        try (Admin admin = Stores.admin()) {
            admin.createAcls(List.of(new AclBinding(new ResourcePattern(ResourceType.TOPIC, topic,
                    PatternType.LITERAL), new AccessControlEntry("User:writer", "*", AclOperation.WRITE,
                            AclPermissionType.ALLOW)))).all().get(30, TimeUnit.SECONDS);
        }
        DeliverResponse answer = sink.deliver(right).getFirst();
        assertThat(answer.hasAck()).as(answer.toString()).isTrue();
        assertThat(Stores.records(topic)).hasSize(1);
    }

    @Test
    void aBrokerOrTopicThatIsNotThereIsTriedAgain() throws Exception {
        Change change = change(UPSERT, ref("page", "P1"), 1);

        assertThat(refused(request("topic", settings.toBuilder().setTopic(topic + "-missing").build(), change)))
                .isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(refused(request("port", settings.toBuilder().setBootstrapServers("localhost:1").build(), change)))
                .isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(refused(request("host", settings.toBuilder().setBootstrapServers("kafka.invalid:9092").build(),
                change))).isEqualTo(Status.Code.UNAVAILABLE);

        assertThat(sink.deliver(request("right", settings, change)).getFirst().hasAck()).isTrue();
    }
}
