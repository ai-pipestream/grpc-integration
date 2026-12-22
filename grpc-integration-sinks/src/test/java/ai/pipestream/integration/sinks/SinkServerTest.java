package ai.pipestream.integration.sinks;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import ai.pipestream.integration.sinks.v1.FilesystemSinkSettings;
import ai.pipestream.integration.sinks.v1.OkfSinkSettings;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliverResponse;
import ai.pipestream.integration.v1.DescribeSinkRequest;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.SinkServiceGrpc;
import ai.pipestream.okf.OkfRuleException;
import ai.pipestream.server.GrpcTransport;
import ai.pipestream.server.TestAuthority;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardWatchEventKinds;
import java.nio.file.WatchKey;
import java.nio.file.WatchService;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The sink process. */
class SinkServerTest {

    private static final Map<String, String> PLAINTEXT = Map.of(GrpcTransport.ENV_SECURITY, "plaintext");

    @TempDir
    Path root;

    @Test
    void eachSinkIdServesThatSink() throws Exception {
        for (String sinkId : new String[] {"filesystem", "s3", "kafka", "okf"}) {
            Map<String, String> env = new HashMap<>(okf(plugins()));
            env.put(SinkServer.ENV_SINK_ID, sinkId);
            try (SinkServer server = SinkServer.start(env)) {
                assertThat(describedBy(server, PLAINTEXT)).isEqualTo(sinkId);
            }
        }
    }

    private static ManagedChannel channel(SinkServer server) {
        return channel(server, PLAINTEXT);
    }

    private static ManagedChannel channel(SinkServer server, Map<String, String> env) {
        return GrpcTransport.from(env).channel("localhost:" + server.port()).build();
    }

    private static String describedBy(SinkServer server, Map<String, String> env) {
        ManagedChannel channel = channel(server, env);
        try {
            return SinkServiceGrpc.newBlockingStub(channel).describeSink(DescribeSinkRequest.getDefaultInstance())
                    .getSink().getSinkId();
        } finally {
            channel.shutdownNow();
        }
    }

    private Path plugins() throws Exception {
        Path plugins = Files.createDirectories(root.resolve("plugins"));
        OkfTestRules.write(plugins);
        return plugins;
    }

    /** The environment of an OKF sink that starts. */
    private Map<String, String> okf(Path plugins) {
        return Map.of(GrpcTransport.ENV_SECURITY, "plaintext", SinkServer.ENV_SINK_ID, "okf",
                SinkServer.ENV_GRPC_PORT, "0", SinkServer.ENV_PLUGIN_DIR, plugins.toString(),
                SinkServer.ENV_STATE_JDBC_URL, "jdbc:sqlite:" + root.resolve("okf.db"),
                SinkServer.ENV_SECRET_KEY, SinkTestSupport.SECRET_KEY);
    }

    private void refused(String variable, String value, String message) throws Exception {
        Map<String, String> env = new HashMap<>(okf(plugins()));
        env.put(variable, value);
        assertThatThrownBy(() -> SinkServer.start(env)).as("%s=%s", variable, value)
                .isInstanceOf(IllegalArgumentException.class).hasMessageStartingWith(variable)
                .hasMessageContaining(message);
    }

    @Test
    void theOkfSinkNeedsADatabaseFileAndAKeyThatOpensIt() throws Exception {
        refused(SinkServer.ENV_STATE_JDBC_URL, "", "is required for the okf sink");
        refused(SinkServer.ENV_STATE_JDBC_URL, "jdbc:sqlite::memory:", "not a file");
        refused(SinkServer.ENV_STATE_JDBC_URL, "jdbc:sqlite:" + root.resolve("missing/okf.db"), "cannot be used");
        refused(SinkServer.ENV_STATE_JDBC_URL, "/var/lib/okf.db", "cannot be used");
        refused(SinkServer.ENV_SECRET_KEY, "", "is required for the okf sink");
        refused(SinkServer.ENV_SECRET_KEY, "c2hvcnQ=", "32 bytes");
        refused(SinkServer.ENV_SECRET_KEY, "not base64!", "32 bytes");
        assertThat(deliver(okf(plugins()), "fake").hasAck()).isTrue();
        refused(SinkServer.ENV_SECRET_KEY, Base64.getEncoder().encodeToString("x".repeat(32).getBytes(
                StandardCharsets.UTF_8)), "does not open the secrets");
    }

    @Test
    void theOkfSinksWritersAreAWholeNumber() throws Exception {
        for (String value : new String[] {"many", "1.5", "4s"}) {
            refused(SinkServer.ENV_OKF_WRITERS, value, "must be a whole number");
        }
        refused(SinkServer.ENV_OKF_WRITERS, "0", "must be 1 or more");
        Map<String, String> env = new HashMap<>(okf(plugins()));
        env.put(SinkServer.ENV_OKF_WRITERS, "2");
        assertThat(deliver(env, "fake").hasAck()).isTrue();
    }

    /** The process stops before the bundle is due; the next one writes it with no delivery. */
    @Test
    void theOkfSinkWritesWhatItAcceptedBeforeItStopped() throws Exception {
        Map<String, String> env = okf(plugins());
        assertThat(deliver(env, "fake").hasAck()).isTrue();
        Path zip = root.resolve("fake/c/bundle.zip");
        assertThat(zip).doesNotExist();

        try (SinkServer server = SinkServer.start(env); WatchService changes = root.getFileSystem()
                .newWatchService()) {
            assertThat(server.sinkId()).isEqualTo("okf");
            Path directory = Files.createDirectories(zip.getParent());
            directory.register(changes, StandardWatchEventKinds.ENTRY_CREATE);
            Instant end = Instant.now().plusSeconds(30);
            while (!Files.exists(directory.resolve("bundle.warc.gz")) && Instant.now().isBefore(end)) {
                WatchKey change = changes.poll(1, TimeUnit.SECONDS);
                if (change != null) {
                    change.reset();
                }
            }
        }

        assertThat(zip).isNotEmptyFile();
        assertThat(root.resolve("fake/c/okf/pages/p1.md")).isNotEmptyFile();
    }

    @Test
    void theOkfSinkMapsWithTheRulesOfThePluginDirectory() throws Exception {
        Map<String, String> env = okf(plugins());

        assertThat(deliver(env, "fake").hasAck()).isTrue();
        assertThat(deliver(env, "other").getError().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION.value());
    }

    @Test
    void theOkfSinkNeedsRuleFilesThatCompile(@TempDir Path empty) throws Exception {
        refused(SinkServer.ENV_PLUGIN_DIR, "", "is required");
        refused(SinkServer.ENV_PLUGIN_DIR, empty.toString(), "no *.okf.txtpb file");
        Path plugins = plugins();
        Files.writeString(plugins.resolve("fake.okf.txtpb"), OkfTestRules.FAKE.replace("entity.ref.kind",
                "entity.ref.nope"), StandardCharsets.UTF_8);
        assertThatThrownBy(() -> SinkServer.start(okf(plugins)))
                .isInstanceOf(OkfRuleException.class).hasMessageContaining("does not compile");
        Files.delete(plugins.resolve("fake.okf.binpb"));
        assertThatThrownBy(() -> SinkServer.start(okf(plugins)))
                .isInstanceOf(OkfRuleException.class).hasMessageContaining("fake.okf.binpb");
    }

    @Test
    void aDeliveryOverTheMessageLimitOfTheProcessIsRefused() throws Exception {
        Map<String, String> env = new HashMap<>(okf(plugins()));
        env.put(GrpcTransport.ENV_MAX_MESSAGE_BYTES, "10000");
        assertThat(deliver(env, "fake").hasAck()).isTrue();

        env.put(GrpcTransport.ENV_MAX_MESSAGE_BYTES, "100");

        assertThatThrownBy(() -> deliver(env, "fake")).isInstanceOf(ExecutionException.class).cause()
                .satisfies(refused -> assertThat(GrpcTransport.messageTooLarge(Status.fromThrowable(refused)))
                        .isTrue());
        assertThatThrownBy(() -> SinkServer.start(Map.of(GrpcTransport.ENV_SECURITY, "plaintext",
                SinkServer.ENV_SINK_ID, "s3", GrpcTransport.ENV_MAX_MESSAGE_BYTES, "4MiB")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("GRPC_MAX_MESSAGE_BYTES");
    }

    private DeliverResponse deliver(Map<String, String> env, String connectorId) throws Exception {
        try (SinkServer server = SinkServer.start(env)) {
            ManagedChannel channel = channel(server);
            try {
                CompletableFuture<DeliverResponse> answer = new CompletableFuture<>();
                StreamObserver<DeliverRequest> stream = SinkServiceGrpc.newStub(channel).deliver(
                        new StreamObserver<>() {
                            @Override
                            public void onNext(DeliverResponse response) {
                                answer.complete(response);
                            }

                            @Override
                            public void onError(Throwable failure) {
                                answer.completeExceptionally(failure);
                            }

                            @Override
                            public void onCompleted() {
                            }
                        });
                stream.onNext(SinkTestSupport.request("d1", OkfSinkSettings.newBuilder().setFilesystem(
                        FilesystemSinkSettings.newBuilder().setDirectory(root.toString())).build(),
                        SinkTestSupport.change(ChangeOperation.CHANGE_OPERATION_UPSERT, EntityRef.newBuilder()
                                .setConnectorId(connectorId).setConnectionId("c").setKind("page").setNativeId("p1")
                                .build(), 1)));
                stream.onCompleted();
                return answer.get(10, TimeUnit.SECONDS);
            } finally {
                channel.shutdownNow();
            }
        }
    }

    @Test
    void anUnknownSinkIdOrPortIsRefused() {
        assertThatThrownBy(() -> SinkServer.start(Map.of(GrpcTransport.ENV_SECURITY, "plaintext",
                SinkServer.ENV_SINK_ID, "warc", SinkServer.ENV_GRPC_PORT, "0")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("SINK_ID");
        assertThatThrownBy(() -> SinkServer.start(Map.of(GrpcTransport.ENV_SECURITY, "plaintext",
                SinkServer.ENV_SINK_ID, "s3", SinkServer.ENV_GRPC_PORT, "x")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("SINK_GRPC_PORT");
    }

    @Test
    void underTlsASinkServesOnlyCallersThatTrustItAndSendItsToken() throws Exception {
        TestAuthority authority = TestAuthority.in(root);
        TestAuthority.Identity identity = authority.issue("sink");
        String trust = authority.certificate().toString();
        try (SinkServer server = SinkServer.start(Map.of(SinkServer.ENV_SINK_ID, "s3", SinkServer.ENV_GRPC_PORT, "0",
                GrpcTransport.ENV_TLS_CERT_FILE, identity.certificate().toString(),
                GrpcTransport.ENV_TLS_KEY_FILE, identity.key().toString(),
                GrpcTransport.ENV_AUTH_TOKENS, "sink-token"))) {
            assertThat(describedBy(server, Map.of(GrpcTransport.ENV_TLS_TRUST_FILE, trust,
                    GrpcTransport.ENV_CALL_TOKEN, "sink-token"))).isEqualTo("s3");
            assertThat(refusal(server, Map.of(GrpcTransport.ENV_TLS_TRUST_FILE, trust)))
                    .isEqualTo(Status.Code.UNAUTHENTICATED);
            assertThat(refusal(server, Map.of(GrpcTransport.ENV_SECURITY, "plaintext",
                    GrpcTransport.ENV_CALL_TOKEN, "sink-token"))).isEqualTo(Status.Code.UNAVAILABLE);
        }
    }

    private static Status.Code refusal(SinkServer server, Map<String, String> env) {
        return catchThrowableOfType(StatusRuntimeException.class, () -> describedBy(server, env)).getStatus()
                .getCode();
    }

    @Test
    void aSinkWithoutTheTlsSettingsIsRefusedAndOpensNoDatabase() throws Exception {
        Map<String, String> env = new HashMap<>(okf(plugins()));
        env.remove(GrpcTransport.ENV_SECURITY);
        assertThatThrownBy(() -> SinkServer.start(env)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(GrpcTransport.ENV_TLS_CERT_FILE);

        TestAuthority.Identity identity = TestAuthority.in(root).issue("sink");
        env.put(GrpcTransport.ENV_TLS_CERT_FILE, identity.certificate().toString());
        env.put(GrpcTransport.ENV_TLS_KEY_FILE, identity.key().toString());
        assertThatThrownBy(() -> SinkServer.start(env)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(GrpcTransport.ENV_AUTH_TOKENS);

        assertThat(root.resolve("okf.db")).doesNotExist();
    }
}
