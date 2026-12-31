package ai.pipestream.integration.sinks;

import static ai.pipestream.integration.sinks.SinkTestSupport.change;
import static ai.pipestream.integration.sinks.SinkTestSupport.ref;
import static ai.pipestream.integration.sinks.SinkTestSupport.request;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.integration.sinks.v1.KafkaSinkSecrets;
import ai.pipestream.integration.sinks.v1.KafkaSinkSettings;
import ai.pipestream.integration.sinks.v1.SinkRecord;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliverResponse;
import ai.pipestream.integration.v1.DeliveryAck;
import com.google.protobuf.Any;
import io.grpc.Status;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnknownServerException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** The Kafka sink over a mock producer. */
class KafkaSinkTest {

    private final List<Properties> built = new CopyOnWriteArrayList<>();
    private final List<MockProducer<String, byte[]>> producers = new CopyOnWriteArrayList<>();
    private volatile boolean autoComplete = true;
    private int sent;
    private final KafkaSink kafka = new KafkaSink(properties -> {
        built.add(properties);
        MockProducer<String, byte[]> producer = new MockProducer<>(autoComplete, new StringSerializer(),
                new ByteArraySerializer());
        producers.add(producer);
        return producer;
    });
    private final KafkaSinkSettings settings = KafkaSinkSettings.newBuilder().setBootstrapServers("broker:9092")
            .setTopic("changes").putProperties("compression.type", "zstd").build();

    @AfterEach
    void stop() {
        kafka.close();
    }

    @Test
    void eachDeliveryIsOneRecordKeyedByTheAssetId() throws Exception {
        Any secrets = Any.pack(KafkaSinkSecrets.newBuilder().putProperties("sasl.jaas.config", "secret").build());
        DeliverRequest delivery = request("d1", settings,
                change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 7)).toBuilder()
                .setSecrets(secrets).build();
        List<DeliverResponse> answers;
        try (SinkTestSupport sink = new SinkTestSupport(kafka)) {
            answers = sink.deliver(delivery, request("d2", settings,
                    change(ChangeOperation.CHANGE_OPERATION_DELETE, ref("page", "P2"), 8)).toBuilder()
                    .setSecrets(secrets).build());
        }

        assertThat(answers).extracting(answer -> answer.getAck().getReceipt())
                .containsExactlyInAnyOrder("changes/0@0", "changes/0@1");
        assertThat(producers).hasSize(1);
        assertThat(producers.getFirst().history()).extracting(ProducerRecord::key)
                .containsExactlyInAnyOrder("fake:conn-1:page:P1", "fake:conn-1:page:P2");
        ProducerRecord<String, byte[]> sent = producers.getFirst().history().stream()
                .filter(record -> record.key().endsWith(":P1")).findFirst().orElseThrow();
        assertThat(sent.topic()).isEqualTo("changes");
        assertThat(SinkRecord.parseFrom(sent.value()).getChange()).isEqualTo(delivery.getChange());
        Properties first = built.getFirst();
        assertThat(first).containsEntry("bootstrap.servers", "broker:9092").containsEntry("acks", "all")
                .containsEntry("enable.idempotence", "true")
                .containsEntry("max.in.flight.requests.per.connection", "1").containsEntry("compression.type", "zstd")
                .containsEntry("sasl.jaas.config", "secret");
    }

    @Test
    void aBindingKeepsItsProducerUntilItsSettingsChange() throws Exception {
        kafka.deliver(request("d1", settings, change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 1)))
                .get(10, TimeUnit.SECONDS);
        kafka.deliver(request("d2", settings, change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 2)))
                .get(10, TimeUnit.SECONDS);
        assertThat(producers).hasSize(1);

        kafka.deliver(request("d3", settings.toBuilder().setTopic("other").build(),
                change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 3))).get(10, TimeUnit.SECONDS);

        assertThat(producers).hasSize(2);
        assertThat(producers.getFirst().closed()).isTrue();
        assertThat(producers.getLast().history()).singleElement()
                .satisfies(record -> assertThat(record.topic()).isEqualTo("other"));
    }

    @Test
    void propertiesTheSinkSetsItselfAreRefused() {
        KafkaSinkSettings own = settings.toBuilder().putProperties("acks", "1").build();

        assertThat(status(kafka.deliver(request("d1", own,
                change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 1)))).getCode())
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(producers).isEmpty();
    }

    @Test
    void aRetriableSendFailureIsUnavailableAndAnyOtherFailsForGood() throws Exception {
        autoComplete = false;
        CompletableFuture<DeliveryAck> timedOut = kafka.deliver(request("d1", settings,
                change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 1)));
        awaitSent(1);
        producers.getFirst().errorNext(new TimeoutException("no broker"));
        assertThat(status(timedOut).getCode()).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(status(timedOut).getDescription()).isEqualTo("TimeoutException: no broker");

        CompletableFuture<DeliveryAck> tooLarge = kafka.deliver(request("d2", settings,
                change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 2)));
        awaitSent(2);
        producers.getFirst().errorNext(new RecordTooLargeException("too large"));
        assertThat(status(tooLarge).getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(status(tooLarge).getDescription()).isEqualTo("RecordTooLargeException: too large");
    }

    @Test
    void aBrokerThatRefusesTheUserIsUnavailable() throws Exception {
        autoComplete = false;
        for (RuntimeException refusal : List.of(new SaslAuthenticationException("wrong password"),
                new TopicAuthorizationException("changes"), new UnknownServerException("broken"))) {
            CompletableFuture<DeliveryAck> refused = kafka.deliver(request("d", settings,
                    change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 1)));
            sent++;
            awaitSent(sent);
            producers.getFirst().errorNext(refusal);
            assertThat(status(refused).getCode()).as(refusal.toString()).isEqualTo(Status.Code.UNAVAILABLE);
        }
    }

    @Test
    void aProducerTakesWhatABrokerTakesUnlessTheSettingsNameASize() throws Exception {
        Change change = change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 1);
        kafka.deliver(request("d1", settings, change)).get(10, TimeUnit.SECONDS);
        kafka.deliver(request("d2", settings.toBuilder().putProperties("max.request.size", "5").build(), change))
                .get(10, TimeUnit.SECONDS);

        String largest = String.valueOf(KafkaSink.DEFAULT_MAX_REQUEST_BYTES);
        assertThat(built.getFirst()).containsEntry("max.request.size", largest)
                .containsEntry("buffer.memory", largest);
        assertThat(built.getLast()).containsEntry("max.request.size", "5").doesNotContainKey("buffer.memory");
    }

    @Test
    void aProducerThatCannotBeBuiltSaysWhyWithoutTheSecrets() {
        Change change = change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 1);
        KafkaSink real = new KafkaSink();
        try {
            Status unresolved = status(real.deliver(request("d1", settings.toBuilder()
                    .setBootstrapServers("kafka.invalid:9092").build(), change)));
            assertThat(unresolved.getCode()).isEqualTo(Status.Code.UNAVAILABLE);
            assertThat(unresolved.getDescription()).contains("bootstrap");

            Status wrong = status(real.deliver(request("d2", settings.toBuilder()
                    .putProperties("compression.type", "zip").build(), change)));
            assertThat(wrong.getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
            assertThat(wrong.getDescription()).contains("compression.type");

            Status secret = status(real.deliver(request("d3", settings, change).toBuilder().setSecrets(Any.pack(
                    KafkaSinkSecrets.newBuilder().putProperties("linger.ms", "hush").build())).build()));
            assertThat(secret.getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
            assertThat(secret.getDescription()).doesNotContain("hush");
        } finally {
            real.close();
        }
    }

    private void awaitSent(int count) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while ((producers.isEmpty() || producers.getFirst().history().size() < count) && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertThat(producers.getFirst().history()).hasSize(count);
    }

    private static Status status(CompletableFuture<DeliveryAck> ack) {
        assertThatThrownBy(() -> ack.get(10, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
                .cause().isInstanceOf(SinkFailure.class);
        try {
            ack.get(10, TimeUnit.SECONDS);
            throw new AssertionError("the delivery succeeded");
        } catch (ExecutionException e) {
            return ((SinkFailure) e.getCause()).status();
        } catch (InterruptedException | java.util.concurrent.TimeoutException e) {
            throw new AssertionError(e);
        }
    }
}
