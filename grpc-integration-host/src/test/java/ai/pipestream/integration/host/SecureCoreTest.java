package ai.pipestream.integration.host;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ActionSupport;
import ai.pipestream.integration.v1.CatalogServiceGrpc;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.ConnectionContext;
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
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.ExtractResponse;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.GetRunRequest;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.StartWatchRequest;
import ai.pipestream.integration.v1.WatchChangesRequest;
import ai.pipestream.integration.v1.WatchChangesResponse;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.server.GrpcTransport;
import ai.pipestream.server.TestAuthority;
import com.google.protobuf.Any;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import com.google.rpc.ErrorInfo;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The core and a connector under TLS, each with bearer tokens of its own, as a deployment runs them. */
class SecureCoreTest {

    private static final EntityRef PAGE = EntityRef.newBuilder().setConnectorId("fake").setConnectionId("conn-1")
            .setKind("page").setNativeId("P1").build();

    @TempDir
    Path dir;

    private final List<AutoCloseable> open = new ArrayList<>();
    private final List<ConnectionContext> extracted = new CopyOnWriteArrayList<>();
    private final List<WatchChangesRequest> watched = new CopyOnWriteArrayList<>();
    private Map<String, String> coreEnv;
    private Map<String, String> clientEnv;
    private String connectorEndpoint;

    @BeforeEach
    void start() throws Exception {
        TestAuthority authority = TestAuthority.in(dir);
        Map<String, String> trust = Map.of(GrpcTransport.ENV_TLS_TRUST_FILE, authority.certificate().toString());
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        coreEnv = with(presenting(authority.issue("core")), trust, Map.of(
                GrpcTransport.ENV_AUTH_TOKENS, "core-token", GrpcTransport.ENV_CALL_TOKEN, "connector-token",
                HostSettings.ENV_GRPC_PORT, "0", HostSettings.ENV_SECRET_KEY, Base64.getEncoder().encodeToString(key),
                HostSettings.ENV_CATALOG_JDBC_URL, "jdbc:sqlite:" + dir.resolve("catalog.db")));
        clientEnv = with(trust, Map.of(GrpcTransport.ENV_CALL_TOKEN, "core-token"));
        Server connector = GrpcTransport.from(with(presenting(authority.issue("connector")),
                Map.of(GrpcTransport.ENV_AUTH_TOKENS, "connector-token"))).server(0).addService(new Pages())
                .build().start();
        open.add(() -> connector.shutdownNow().awaitTermination(5, TimeUnit.SECONDS));
        connectorEndpoint = "localhost:" + connector.getPort();
    }

    @AfterEach
    void stop() throws Exception {
        for (AutoCloseable closeable : open.reversed()) {
            closeable.close();
        }
    }

    @SafeVarargs
    private static Map<String, String> with(Map<String, String>... parts) {
        Map<String, String> env = new HashMap<>();
        for (Map<String, String> part : parts) {
            env.putAll(part);
        }
        return env;
    }

    private static Map<String, String> presenting(TestAuthority.Identity identity) {
        return Map.of(GrpcTransport.ENV_TLS_CERT_FILE, identity.certificate().toString(),
                GrpcTransport.ENV_TLS_KEY_FILE, identity.key().toString());
    }

    private IntegrationHost host(Map<String, String> env) throws Exception {
        IntegrationHost host = IntegrationHost.start(HostSettings.from(env));
        open.add(host);
        return host;
    }

    private ManagedChannel channel(IntegrationHost host, Map<String, String> env) {
        ManagedChannel channel = GrpcTransport.from(env).channel("localhost:" + host.port()).build();
        open.add(() -> channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS));
        return channel;
    }

    private void registerAndConnect(ManagedChannel channel) {
        CatalogServiceGrpc.CatalogServiceBlockingStub catalog = CatalogServiceGrpc.newBlockingStub(channel);
        catalog.registerConnector(RegisterConnectorRequest.newBuilder().setEndpoint(connectorEndpoint).build());
        catalog.createConnection(CreateConnectionRequest.newBuilder().setConnection(Connection.newBuilder()
                .setConnectionId("conn-1").setConnectorId("fake").setDisplayName("Fake one")
                .setSettings(Any.pack(Duration.newBuilder().setSeconds(30).build()))
                .setSecrets(Any.pack(Timestamp.newBuilder().setSeconds(42).build()))).build());
    }

    /** Waits for a run to end and returns it. */
    private static Run ended(ManagedChannel channel, String runId) {
        EntityServiceGrpc.EntityServiceBlockingStub entities = EntityServiceGrpc.newBlockingStub(channel)
                .withDeadlineAfter(30, TimeUnit.SECONDS);
        entities.watchRun(WatchRunRequest.newBuilder().setRunId(runId).build()).forEachRemaining(frame -> { });
        return entities.getRun(GetRunRequest.newBuilder().setRunId(runId).build()).getRun();
    }

    private static Run extract(ManagedChannel channel) {
        return ended(channel, EntityServiceGrpc.newBlockingStub(channel).startExtract(StartExtractRequest.newBuilder()
                .setConnectionId("conn-1").build()).getRun().getRunId());
    }

    @Test
    void aRunCarriesTheConnectionsSecretsOverTlsAndRecordsWhatTheConnectorSends() throws Exception {
        ManagedChannel channel = channel(host(coreEnv), clientEnv);
        registerAndConnect(channel);

        assertThat(extract(channel).getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);

        assertThat(extracted).singleElement().satisfies(connection -> assertThat(connection.getSecrets()
                .unpack(Timestamp.class).getSeconds()).isEqualTo(42));
        assertThat(LedgerServiceGrpc.newBlockingStub(channel).getAsset(GetAssetRequest.newBuilder().setRef(PAGE)
                .build()).getAsset().getRevisionId()).isEqualTo("r1");
    }

    @Test
    void theCoreRefusesACallerWithoutItsToken() throws Exception {
        ManagedChannel anonymous = channel(host(coreEnv), Map.of(GrpcTransport.ENV_TLS_TRUST_FILE,
                clientEnv.get(GrpcTransport.ENV_TLS_TRUST_FILE)));

        StatusRuntimeException refused = catchThrowableOfType(StatusRuntimeException.class,
                () -> registerAndConnect(anonymous));

        assertThat(refused.getStatus().getCode()).isEqualTo(Status.Code.UNAUTHENTICATED);
        assertThat(GrpcTransport.callerRefused(refused)).isTrue();
    }

    @Test
    void runsOfACoreWhoseTokenTheConnectorDoesNotAcceptFailWithItsRefusal() throws Exception {
        IntegrationHost first = host(coreEnv);
        registerAndConnect(channel(first, clientEnv));
        first.close();
        ManagedChannel channel = channel(host(with(coreEnv, Map.of(GrpcTransport.ENV_CALL_TOKEN, "wrong"))),
                clientEnv);

        assertRefused(extract(channel), "Extract");
        assertRefused(ended(channel, EntityServiceGrpc.newBlockingStub(channel).startWatch(StartWatchRequest
                .newBuilder().setConnectionId("conn-1").build()).getRun().getRunId()), "WatchChanges");

        assertThat(extracted).isEmpty();
        assertThat(watched).isEmpty();
    }

    private static void assertRefused(Run run, String rpc) throws Exception {
        assertThat(run.getState()).isEqualTo(RunState.RUN_STATE_FAILED);
        assertThat(run.getError().getCode()).isEqualTo(Status.Code.UNAUTHENTICATED.value());
        assertThat(run.getError().getMessage()).isEqualTo("ai.pipestream.integration.v1.ConnectorService/" + rpc
                + " needs a bearer token this server accepts");
        assertThat(run.getError().getDetails(0).unpack(ErrorInfo.class).getReason())
                .isEqualTo("CALLER_UNAUTHENTICATED");
    }

    /** A connector with one page; it keeps the connections its Extract calls carry. */
    private final class Pages extends ConnectorServiceGrpc.ConnectorServiceImplBase {

        @Override
        public void describe(DescribeRequest request, StreamObserver<DescribeResponse> observer) {
            observer.onNext(DescribeResponse.newBuilder().setConnector(ConnectorDescriptor.newBuilder()
                    .setConnectorId("fake").setDisplayName("Fake").setVersion("1")
                    .setSettingsType("google.protobuf.Duration").setSecretsType("google.protobuf.Timestamp")
                    .setTypes(FileDescriptorSet.newBuilder().addFile(Duration.getDescriptor().getFile().toProto())
                            .addFile(Timestamp.getDescriptor().getFile().toProto()))
                    .addKinds(EntityKind.newBuilder().setKind("page").setTopLevel(true)
                            .setPayloadType("google.protobuf.Timestamp")
                            .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_EXTRACT))
                            .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_WATCH)))).build());
            observer.onCompleted();
        }

        @Override
        public void extract(ExtractRequest request, StreamObserver<ExtractResponse> observer) {
            extracted.add(request.getConnection());
            Timestamp at = Timestamp.newBuilder().setSeconds(1_800_000_000L).build();
            observer.onNext(ExtractResponse.newBuilder().setEvent(ExtractEvent.newBuilder().setChange(
                    Change.newBuilder().setChangeId("c1").setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT)
                            .setSource(ChangeSource.CHANGE_SOURCE_CRAWL).setOccurredAt(at)
                            .setEntity(Entity.newBuilder().setRef(PAGE).setRevisionId("r1").setObservedAt(at)
                                    .setPayload(Any.pack(at))))).build());
            observer.onNext(ExtractResponse.newBuilder().setEvent(ExtractEvent.newBuilder().setPassCompleted(
                    PassCompleted.newBuilder().putEntityCounts("page", 1))).build());
            observer.onCompleted();
        }

        @Override
        public StreamObserver<WatchChangesRequest> watchChanges(StreamObserver<WatchChangesResponse> observer) {
            return new StreamObserver<>() {
                @Override
                public void onNext(WatchChangesRequest request) {
                    watched.add(request);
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
