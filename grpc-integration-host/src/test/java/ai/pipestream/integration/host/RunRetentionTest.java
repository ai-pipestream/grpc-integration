package ai.pipestream.integration.host;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ActionSupport;
import ai.pipestream.integration.v1.CancelRunRequest;
import ai.pipestream.integration.v1.CatalogServiceGrpc;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.DescribeResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.GetRunRequest;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ListRunsRequest;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.ReconcileEntitiesRequest;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.StartWatchRequest;
import ai.pipestream.integration.v1.WatchChangesRequest;
import ai.pipestream.integration.v1.WatchChangesResponse;
import ai.pipestream.integration.v1.WatchOpen;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.server.GrpcTransport;
import com.google.protobuf.Any;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Timestamp;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A core that keeps runs for a second removes the ended ones and, of a watch
 * run that goes on, the old frames and passes; the watch run still resumes
 * from its checkpoint when the process starts again.
 */
class RunRetentionTest {

    private static final GrpcTransport TRANSPORT = GrpcTransport.from(
            Map.of(GrpcTransport.ENV_SECURITY, "plaintext"));
    private static final Timestamp AT = Timestamp.newBuilder().setSeconds(1_800_000_000L).build();

    @TempDir
    Path dir;

    /** The opens of the connector's change feed, each with the stream that answers it. */
    private final BlockingQueue<Feed> feeds = new LinkedBlockingQueue<>();
    private Server source;
    private Map<String, String> env;

    /** One open change feed. */
    private record Feed(WatchOpen open, StreamObserver<WatchChangesResponse> frames, AtomicLong sent) {

        void send(ExtractEvent event) {
            frames.onNext(WatchChangesResponse.newBuilder().setSequence(sent.incrementAndGet()).setEvent(event)
                    .build());
        }

        void sendPass(String page, String cursor) {
            send(ExtractEvent.newBuilder().setChange(Change.newBuilder().setChangeId("change-" + page)
                    .setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT).setSource(ChangeSource.CHANGE_SOURCE_CRAWL)
                    .setOccurredAt(AT).setEntity(Entity.newBuilder().setRef(EntityRef.newBuilder()
                            .setConnectorId("fake").setConnectionId("conn-1").setKind("page").setNativeId(page))
                            .setRevisionId("r1").setObservedAt(AT).setPayload(Any.pack(AT)))).build());
            send(ExtractEvent.newBuilder().setPassCompleted(PassCompleted.newBuilder()
                    .addCursors(ScopeCursor.newBuilder().setCursor(cursor))).build());
        }
    }

    @BeforeEach
    void startSource() throws Exception {
        source = TRANSPORT.server(0).addService(new Pages()).build().start();
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        env = Map.of(GrpcTransport.ENV_SECURITY, "plaintext", HostSettings.ENV_GRPC_PORT, "0",
                HostSettings.ENV_SECRET_KEY, Base64.getEncoder().encodeToString(key),
                HostSettings.ENV_RUN_RETENTION_SECONDS, "1",
                HostSettings.ENV_LEDGER_JDBC_URL, "jdbc:sqlite:" + dir.resolve("ledger.db"),
                HostSettings.ENV_CATALOG_JDBC_URL, "jdbc:sqlite:" + dir.resolve("catalog.db"),
                HostSettings.ENV_RUN_JDBC_URL, "jdbc:sqlite:" + dir.resolve("runs.db"),
                HostSettings.ENV_PAYLOAD_JDBC_URL, "jdbc:sqlite:" + dir.resolve("payloads.db"));
    }

    @AfterEach
    void stopSource() throws Exception {
        source.shutdownNow().awaitTermination();
    }

    /** Calls a core started over the stores of the test. */
    private interface Calls {
        void on(ManagedChannel channel, EntityServiceGrpc.EntityServiceBlockingStub entities) throws Exception;
    }

    private void core(Calls calls) throws Exception {
        try (IntegrationHost host = IntegrationHost.start(HostSettings.from(env))) {
            ManagedChannel channel = TRANSPORT.channel("localhost:" + host.port()).build();
            try {
                calls.on(channel, EntityServiceGrpc.newBlockingStub(channel)
                        .withDeadlineAfter(60, TimeUnit.SECONDS));
            } finally {
                channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            }
        }
    }

    private Feed feed() throws InterruptedException {
        Feed feed = feeds.poll(10, TimeUnit.SECONDS);
        assertThat(feed).as("an open change feed").isNotNull();
        return feed;
    }

    private static Run until(EntityServiceGrpc.EntityServiceBlockingStub entities, String runId, Predicate<Run> done)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        Run run = run(entities, runId);
        while (!done.test(run) && System.nanoTime() < deadline) {
            Thread.sleep(50);
            run = run(entities, runId);
        }
        assertThat(done).as("the run got there: %s", run).accepts(run);
        return run;
    }

    private static Run run(EntityServiceGrpc.EntityServiceBlockingStub entities, String runId) {
        return entities.getRun(GetRunRequest.newBuilder().setRunId(runId).build()).getRun();
    }

    private static Status.Code refusal(ThrowingCallable call) {
        return catchThrowableOfType(StatusRuntimeException.class, call).getStatus().getCode();
    }

    @Test
    void aWatchRunLosesItsOldFramesAndResumesFromItsCheckpoint() throws Exception {
        AtomicReference<Run> left = new AtomicReference<>();
        core((channel, entities) -> {
            CatalogServiceGrpc.CatalogServiceBlockingStub catalog = CatalogServiceGrpc.newBlockingStub(channel);
            catalog.registerConnector(RegisterConnectorRequest.newBuilder()
                    .setEndpoint("localhost:" + source.getPort()).build());
            catalog.createConnection(CreateConnectionRequest.newBuilder().setConnection(Connection.newBuilder()
                    .setConnectionId("conn-1").setConnectorId("fake").setDisplayName("One")
                    .setSettings(Any.pack(AT)).setSecrets(Any.pack(AT))).build());
            String runId = entities.startWatch(StartWatchRequest.newBuilder().setConnectionId("conn-1").build())
                    .getRun().getRunId();
            Feed feed = feed();
            feed.sendPass("P1", "c1");
            feed.sendPass("P2", "c2");

            Run pruned = until(entities, runId, run -> run.getPasses() == 2 && run.getFirstSequence() == 6);

            assertThat(pruned.getLastSequence()).isEqualTo(6);
            assertThat(pruned.getState()).isEqualTo(RunState.RUN_STATE_RUNNING);
            assertThat(refusal(() -> entities.watchRun(WatchRunRequest.newBuilder().setRunId(runId)
                    .setAfterSequence(2).build()).hasNext())).isEqualTo(Status.Code.OUT_OF_RANGE);
            assertThat(refusal(() -> entities.reconcileEntities(ReconcileEntitiesRequest.newBuilder()
                    .setConnectionId("conn-1").setRunId(runId + "-pass-1").build())))
                    .isEqualTo(Status.Code.NOT_FOUND);
            left.set(pruned);
        });
        core((channel, entities) -> {
            String runId = left.get().getRunId();
            Feed resumed = feed();
            resumed.sendPass("P3", "c3");

            Run running = until(entities, runId, run -> run.getPasses() == 3);

            assertThat(resumed.open().getRunId()).isEqualTo(runId);
            assertThat(resumed.open().getSinceList()).extracting(ScopeCursor::getCursor).containsExactly("c2");
            assertThat(running.getState()).isEqualTo(RunState.RUN_STATE_RUNNING);
            assertThat(running.getLastSequence()).isEqualTo(9);
            assertThat(LedgerServiceGrpc.newBlockingStub(channel).listAssets(ListAssetsRequest.newBuilder()
                    .setConnectionId("conn-1").build()).getAssetsList())
                    .extracting(asset -> asset.getRef().getNativeId()).containsExactlyInAnyOrder("P1", "P2", "P3");

            entities.cancelRun(CancelRunRequest.newBuilder().setRunId(runId).build());
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (entities.listRuns(ListRunsRequest.getDefaultInstance()).getRunsCount() > 0
                    && System.nanoTime() < deadline) {
                Thread.sleep(50);
            }
            assertThat(refusal(() -> run(entities, runId))).isEqualTo(Status.Code.NOT_FOUND);
        });
    }

    /** A connector whose change feed the test answers. */
    private final class Pages extends ConnectorServiceGrpc.ConnectorServiceImplBase {

        @Override
        public void describe(DescribeRequest request, StreamObserver<DescribeResponse> observer) {
            observer.onNext(DescribeResponse.newBuilder().setConnector(ConnectorDescriptor.newBuilder()
                    .setConnectorId("fake").setDisplayName("Fake").setVersion("1")
                    .setSettingsType("google.protobuf.Timestamp").setSecretsType("google.protobuf.Timestamp")
                    .setTypes(FileDescriptorSet.newBuilder()
                            .addFile(Timestamp.getDescriptor().getFile().toProto()))
                    .addKinds(EntityKind.newBuilder().setKind("page").setTopLevel(true)
                            .setPayloadType("google.protobuf.Timestamp")
                            .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_WATCH)))).build());
            observer.onCompleted();
        }

        @Override
        public StreamObserver<WatchChangesRequest> watchChanges(StreamObserver<WatchChangesResponse> observer) {
            return new StreamObserver<>() {
                @Override
                public void onNext(WatchChangesRequest request) {
                    if (request.hasOpen()) {
                        feeds.add(new Feed(request.getOpen(), observer, new AtomicLong()));
                    }
                }

                @Override
                public void onError(Throwable failure) {
                    // the core ended the stream
                }

                @Override
                public void onCompleted() {
                    observer.onCompleted();
                }
            };
        }
    }
}
