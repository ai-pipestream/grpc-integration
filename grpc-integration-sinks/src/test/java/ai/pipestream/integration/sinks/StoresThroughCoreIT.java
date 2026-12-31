package ai.pipestream.integration.sinks;

import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.host.HostSettings;
import ai.pipestream.integration.host.IntegrationHost;
import ai.pipestream.integration.sinks.v1.KafkaSinkSecrets;
import ai.pipestream.integration.sinks.v1.SinkRecord;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ActionSupport;
import ai.pipestream.integration.v1.CatalogServiceGrpc;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.DeliveryState;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.DescribeResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.ExtractResponse;
import ai.pipestream.integration.v1.ListSinkBindingStatesRequest;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.PutSinkBindingRequest;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import ai.pipestream.integration.v1.RegisterSinkRequest;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.SinkBindingState;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import ai.pipestream.server.GrpcTransport;
import com.google.protobuf.Any;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Duration;
import com.google.protobuf.Message;
import com.google.protobuf.StringValue;
import com.google.protobuf.Timestamp;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.stub.StreamObserver;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.S3Object;

/**
 * The core delivering what a connector's runs record to an S3 and a Kafka sink process, which write to the stores of
 * {@code compose/stores.yml}: what the stores hold in the end is what the source held.
 */
@EnabledIfSystemProperty(named = Stores.ENABLED, matches = "true")
class StoresThroughCoreIT {

    private static final GrpcTransport TRANSPORT = GrpcTransport.from(
            Map.of(GrpcTransport.ENV_SECURITY, "plaintext"));
    private static final Timestamp READ_AT = Timestamp.newBuilder().setSeconds(1_800_000_000L).build();
    private static final String DELETED = "(deleted)";
    private static final int PAGES = 60;
    private static final long WAIT_SECONDS = 120;

    private final String name = Stores.unique("stores-core");
    private final S3Client s3 = Stores.s3();
    /** The text of each page of the source. */
    private final Map<String, String> pages = new ConcurrentSkipListMap<>();
    /** What the stores should hold: the source's pages and the ones it no longer has. */
    private final Map<String, String> expected = new TreeMap<>();
    private Server source;
    private IntegrationHost host;
    private SinkServer s3Sink;
    private SinkServer kafkaSink;
    private ManagedChannel channel;
    private CatalogServiceGrpc.CatalogServiceBlockingStub catalog;
    private EntityServiceGrpc.EntityServiceBlockingStub entities;

    @BeforeEach
    void start() throws Exception {
        s3.createBucket(request -> request.bucket(name));
        Stores.createTopic(name, 3);
        source = TRANSPORT.server(0).addService(new Pages()).build().start();
        s3Sink = sink("s3");
        kafkaSink = sink("kafka");
        host = IntegrationHost.start(HostSettings.from(Map.of(HostSettings.ENV_GRPC_PORT, "0",
                GrpcTransport.ENV_SECURITY, "plaintext", HostSettings.ENV_SECRET_KEY, SinkTestSupport.SECRET_KEY)));
        channel = TRANSPORT.channel("localhost:" + host.port()).build();
        catalog = CatalogServiceGrpc.newBlockingStub(channel);
        entities = EntityServiceGrpc.newBlockingStub(channel);
        catalog.registerConnector(RegisterConnectorRequest.newBuilder()
                .setEndpoint("localhost:" + source.getPort()).build());
        catalog.createConnection(CreateConnectionRequest.newBuilder().setConnection(Connection.newBuilder()
                .setConnectionId("conn-1").setConnectorId("fake").setDisplayName("Fake one")
                .setSettings(Any.pack(Duration.getDefaultInstance()))
                .setSecrets(Any.pack(Timestamp.getDefaultInstance()))).build());
        catalog.registerSink(RegisterSinkRequest.newBuilder().setEndpoint("localhost:" + s3Sink.port()).build());
        catalog.registerSink(RegisterSinkRequest.newBuilder().setEndpoint("localhost:" + kafkaSink.port()).build());
        for (int i = 0; i < PAGES; i++) {
            write("P" + i, "first text of " + i);
        }
    }

    private static SinkServer sink(String sinkId) throws Exception {
        return SinkServer.start(Map.of(GrpcTransport.ENV_SECURITY, "plaintext", SinkServer.ENV_SINK_ID, sinkId,
                SinkServer.ENV_GRPC_PORT, "0"));
    }

    @AfterEach
    void stop() throws Exception {
        channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        host.close();
        s3Sink.close();
        kafkaSink.close();
        source.shutdownNow().awaitTermination();
        s3.close();
    }

    /** Lists every page of the source in full. */
    private final class Pages extends ConnectorServiceGrpc.ConnectorServiceImplBase {

        @Override
        public void describe(DescribeRequest request, StreamObserver<DescribeResponse> observer) {
            observer.onNext(DescribeResponse.newBuilder().setConnector(ConnectorDescriptor.newBuilder()
                    .setConnectorId("fake").setDisplayName("Fake").setVersion("1")
                    .setSettingsType("google.protobuf.Duration").setSecretsType("google.protobuf.Timestamp")
                    .setTypes(FileDescriptorSet.newBuilder().addFile(Duration.getDescriptor().getFile().toProto())
                            .addFile(Timestamp.getDescriptor().getFile().toProto())
                            .addFile(StringValue.getDescriptor().getFile().toProto()))
                    .addKinds(EntityKind.newBuilder().setKind("page").setPayloadType("google.protobuf.StringValue")
                            .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_EXTRACT))))
                    .build());
            observer.onCompleted();
        }

        @Override
        public void extract(ExtractRequest request, StreamObserver<ExtractResponse> observer) {
            pages.forEach((id, text) -> send(observer, ExtractEvent.newBuilder().setChange(Change.newBuilder()
                    .setChangeId(id).setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT).setOccurredAt(READ_AT)
                    .setEntity(Entity.newBuilder().setRef(EntityRef.newBuilder().setConnectorId("fake")
                            .setConnectionId("conn-1").setKind("page").setNativeId(id)).setObservedAt(READ_AT)
                            .setPayload(Any.pack(StringValue.of(text)))))));
            send(observer, ExtractEvent.newBuilder().setScopeCompleted(ScopeCompleted.newBuilder()
                    .addEnumeratedKinds("page")));
            send(observer, ExtractEvent.newBuilder().setPassCompleted(PassCompleted.getDefaultInstance()));
            observer.onCompleted();
        }

        private void send(StreamObserver<ExtractResponse> observer, ExtractEvent.Builder event) {
            observer.onNext(ExtractResponse.newBuilder().setEvent(event).build());
        }
    }

    private void write(String id, String text) {
        pages.put(id, text);
        expected.put(id, text);
    }

    private void delete(String id) {
        pages.remove(id);
        expected.put(id, DELETED);
    }

    private void extract() {
        String runId = entities.startExtract(StartExtractRequest.newBuilder().setConnectionId("conn-1")
                .setReconcile(true).build())
                .getRun().getRunId();
        WatchRunResponse[] last = new WatchRunResponse[1];
        entities.withDeadlineAfter(60, TimeUnit.SECONDS).watchRun(WatchRunRequest.newBuilder().setRunId(runId)
                .build()).forEachRemaining(frame -> last[0] = frame);
        assertThat(last[0].getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
    }

    private void bind(String sinkId, Message settings, Message secrets) {
        catalog.putSinkBinding(PutSinkBindingRequest.newBuilder().setBinding(SinkBinding.newBuilder()
                .setBindingId(sinkId).setSinkId(sinkId).setConnectionId("conn-1").setSettings(Any.pack(settings))
                .setSecrets(Any.pack(secrets))).build());
    }

    private void bindS3(String secret) {
        bind("s3", Stores.s3Settings(name), Stores.s3Secrets().toBuilder().setSecretAccessKey(secret).build());
    }

    private void bindKafka(String bootstrapServers) {
        bind("kafka", Stores.kafkaSettings(name).toBuilder().setBootstrapServers(bootstrapServers)
                .putProperties("max.block.ms", "3000").putProperties("request.timeout.ms", "2000")
                .putProperties("delivery.timeout.ms", "5000").putProperties("linger.ms", "0").build(),
                KafkaSinkSecrets.getDefaultInstance());
    }

    private static void read(Map<String, String> held, byte[] value) throws Exception {
        Change change = SinkRecord.parseFrom(value).getChange();
        boolean deleted = change.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE;
        held.put(change.getEntity().getRef().getNativeId(), deleted ? DELETED
                : change.getEntity().getPayload().unpack(StringValue.class).getValue());
    }

    private Map<String, String> inS3() throws Exception {
        Map<String, String> held = new TreeMap<>();
        for (S3Object object : s3.listObjectsV2Paginator(request -> request.bucket(name)).contents()) {
            read(held, s3.getObjectAsBytes(request -> request.bucket(name).key(object.key())).asByteArray());
        }
        return held;
    }

    /** The latest record of each key, as a reader of the topic from its start ends up with. */
    private Map<String, String> inKafka() throws Exception {
        Map<String, String> held = new TreeMap<>();
        for (ConsumerRecord<String, byte[]> record : Stores.records(name)) {
            read(held, record.value());
        }
        return held;
    }

    private SinkBindingState state(String bindingId) {
        return entities.listSinkBindingStates(ListSinkBindingStatesRequest.newBuilder().addBindingIds(bindingId)
                .build()).getStates(0);
    }

    /** What a store is read with. */
    @FunctionalInterface
    private interface Held {
        Map<String, String> read() throws Exception;
    }

    private void awaitExpected(Held store) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        Map<String, String> held = store.read();
        while (!held.equals(expected) && System.nanoTime() < deadline) {
            Thread.sleep(500);
            held = store.read();
        }
        assertThat(held).isEqualTo(expected);
    }

    private void awaitPaused(String bindingId) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        while (state(bindingId).getState() != DeliveryState.DELIVERY_STATE_PAUSED && System.nanoTime() < deadline) {
            Thread.sleep(200);
        }
        assertThat(state(bindingId).getState()).isEqualTo(DeliveryState.DELIVERY_STATE_PAUSED);
    }

    @Test
    void bothStoresEndUpWithWhatTheSourceHoldsAlsoAfterTheyWereDown() throws Exception {
        bindS3(Stores.s3Secrets().getSecretAccessKey());
        bindKafka(Stores.kafka());
        extract();
        awaitExpected(this::inS3);
        awaitExpected(this::inKafka);

        Stores.compose("stop", "s3", "kafka");
        try {
            for (int i = 0; i < 20; i++) {
                write("P" + i, "text of " + i + " written while the stores were down");
                delete("P" + (20 + i));
                write("N" + i, "a new page");
            }
            extract();
            awaitPaused("s3");
            awaitPaused("kafka");
        } finally {
            Stores.compose("up", "--detach", "--no-recreate", "--wait");
        }

        awaitExpected(this::inS3);
        awaitExpected(this::inKafka);
    }

    @Test
    void nothingIsLostWhileTheKeysOrTheAddressAreWrong() throws Exception {
        bindS3("rotated away");
        bindKafka("kafka.invalid:9092");
        extract();
        awaitPaused("s3");
        awaitPaused("kafka");
        assertThat(inS3()).isEqualTo(Collections.emptyMap());

        bindS3(Stores.s3Secrets().getSecretAccessKey());
        bindKafka(Stores.kafka());

        awaitExpected(this::inS3);
        awaitExpected(this::inKafka);
    }
}
