package ai.pipestream.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.ProbeRequest;
import ai.pipestream.integration.v1.ProbeResponse;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.health.v1.HealthCheckRequest;
import io.grpc.health.v1.HealthCheckResponse;
import io.grpc.health.v1.HealthGrpc;
import io.grpc.protobuf.services.HealthStatusManager;
import io.grpc.protobuf.services.ProtoReflectionServiceV1;
import io.grpc.reflection.v1.ServerReflectionGrpc;
import io.grpc.reflection.v1.ServerReflectionRequest;
import io.grpc.reflection.v1.ServerReflectionResponse;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.StreamObserver;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Who can call a server over a real port under TLS, tokens and client certificates, and who is refused. */
class GrpcTransportSecurityTest {

    @TempDir
    static Path dir;

    private static TestAuthority authority;
    private static TestAuthority stranger;
    private static TestAuthority.Identity server;
    private static TestAuthority.Identity client;

    private final List<AutoCloseable> open = new ArrayList<>();
    private final List<Optional<String>> authorizations = new CopyOnWriteArrayList<>();
    private final AtomicInteger probes = new AtomicInteger();

    @BeforeAll
    static void certificates() throws Exception {
        authority = TestAuthority.in(Files.createDirectory(dir.resolve("ours")));
        stranger = TestAuthority.in(Files.createDirectory(dir.resolve("strangers")));
        server = authority.issue("server");
        client = authority.issue("client");
    }

    @AfterEach
    void stop() throws Exception {
        for (AutoCloseable closeable : open.reversed()) {
            closeable.close();
        }
    }

    private static Map<String, String> with(Map<String, String> env, String variable, String value) {
        Map<String, String> changed = new HashMap<>(env);
        changed.put(variable, value);
        return changed;
    }

    private static Map<String, String> presenting(TestAuthority.Identity identity) {
        return Map.of(GrpcTransport.ENV_TLS_CERT_FILE, identity.certificate().toString(),
                GrpcTransport.ENV_TLS_KEY_FILE, identity.key().toString());
    }

    private static Map<String, String> trusting(Map<String, String> env, TestAuthority trusted) {
        return with(env, GrpcTransport.ENV_TLS_TRUST_FILE, trusted.certificate().toString());
    }

    private static Map<String, String> tokenServer(String tokens) {
        return with(presenting(server), GrpcTransport.ENV_AUTH_TOKENS, tokens);
    }

    private static Map<String, String> caller(String token) {
        return with(trusting(Map.of(), authority), GrpcTransport.ENV_CALL_TOKEN, token);
    }

    /** Starts a connector with health and reflection on a port of its own. */
    private int serve(Map<String, String> env) throws Exception {
        HealthStatusManager health = new HealthStatusManager();
        Server started = GrpcTransport.from(env).server(0).intercept(new ServerInterceptor() {
            @Override
            public <Q, R> ServerCall.Listener<Q> interceptCall(ServerCall<Q, R> call, Metadata headers,
                    ServerCallHandler<Q, R> next) {
                authorizations.add(Optional.ofNullable(headers.get(CallerCheck.AUTHORIZATION)));
                return next.startCall(call, headers);
            }
        }).addService(new ConnectorServiceGrpc.ConnectorServiceImplBase() {
            @Override
            public void probe(ProbeRequest request, StreamObserver<ProbeResponse> observer) {
                probes.incrementAndGet();
                observer.onNext(ProbeResponse.newBuilder().setOk(true).build());
                observer.onCompleted();
            }
        }).addService(health.getHealthService()).addService(ProtoReflectionServiceV1.newInstance()).build().start();
        open.add(() -> started.shutdownNow().awaitTermination(5, TimeUnit.SECONDS));
        return started.getPort();
    }

    private ManagedChannel channel(Map<String, String> env, int port) {
        ManagedChannel channel = GrpcTransport.from(env).channel("localhost:" + port).build();
        open.add(() -> channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS));
        return channel;
    }

    private boolean probe(Map<String, String> env, int port) {
        return ConnectorServiceGrpc.newBlockingStub(channel(env, port)).withDeadlineAfter(20, TimeUnit.SECONDS)
                .probe(ProbeRequest.getDefaultInstance()).getOk();
    }

    private Status refused(Map<String, String> env, int port) {
        int before = probes.get();
        StatusRuntimeException failed = catchThrowableOfType(StatusRuntimeException.class, () -> probe(env, port));
        assertThat(failed).isNotNull();
        assertThat(probes).as("handlers started by a refused call").hasValue(before);
        return failed.getStatus();
    }

    @Test
    void aTlsChannelThatTrustsTheServersAuthorityIsServed() throws Exception {
        assertThat(probe(caller("one"), serve(tokenServer("one")))).isTrue();
    }

    @Test
    void aPlaintextChannelToATlsServerFails() throws Exception {
        Map<String, String> plaintext = Map.of(GrpcTransport.ENV_SECURITY, "plaintext",
                GrpcTransport.ENV_CALL_TOKEN, "one");

        assertThat(refused(plaintext, serve(tokenServer("one"))).getCode()).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(authorizations).isEmpty();
    }

    @Test
    void aTlsChannelThatDoesNotTrustTheServersAuthorityFailsAndSendsItNothing() throws Exception {
        int port = serve(tokenServer("one"));
        Map<String, String> jvmTrust = Map.of(GrpcTransport.ENV_CALL_TOKEN, "one");

        assertThat(refused(jvmTrust, port).getCode()).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(refused(trusting(jvmTrust, stranger), port).getCode()).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(authorizations).isEmpty();
    }

    @Test
    void aTlsChannelRefusesACertificateForAnotherHost() throws Exception {
        int port = serve(tokenServer("one"));
        ManagedChannel channel = GrpcTransport.from(caller("one")).channel("localhost:" + port)
                .overrideAuthority("core.example").build();
        open.add(() -> channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS));

        StatusRuntimeException failed = catchThrowableOfType(StatusRuntimeException.class,
                () -> ConnectorServiceGrpc.newBlockingStub(channel).withDeadlineAfter(20, TimeUnit.SECONDS)
                        .probe(ProbeRequest.getDefaultInstance()));

        assertThat(failed.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(authorizations).isEmpty();
    }

    @Test
    void aCallWithoutAnAcceptedTokenIsRefusedBeforeItsHandlerRuns() throws Exception {
        int port = serve(tokenServer("one"));

        for (Map<String, String> caller : List.of(trusting(Map.of(), authority), caller("two"), caller("on"),
                caller("one1"))) {
            Status status = refused(caller, port);
            assertThat(status.getCode()).isEqualTo(Status.Code.UNAUTHENTICATED);
            assertThat(status.getDescription()).isEqualTo("ai.pipestream.integration.v1.ConnectorService/Probe needs"
                    + " a bearer token this server accepts");
        }
        assertThat(probe(caller("one"), port)).isTrue();
    }

    @Test
    void everyAcceptedTokenIsAcceptedSoOneCanReplaceTheOther() throws Exception {
        int port = serve(tokenServer("old, new"));

        assertThat(probe(caller("old"), port)).isTrue();
        assertThat(probe(caller("new"), port)).isTrue();
        assertThat(refused(caller("older"), port).getCode())
                .isEqualTo(Status.Code.UNAUTHENTICATED);
    }

    @Test
    void tokensAreCheckedUnderPlaintextWhenSet() throws Exception {
        Map<String, String> plaintext = Map.of(GrpcTransport.ENV_SECURITY, "plaintext");
        int port = serve(with(plaintext, GrpcTransport.ENV_AUTH_TOKENS, "one"));

        assertThat(refused(plaintext, port).getCode()).isEqualTo(Status.Code.UNAUTHENTICATED);
        assertThat(probe(with(plaintext, GrpcTransport.ENV_CALL_TOKEN, "one"), port)).isTrue();
    }

    @Test
    void healthNeedsNoTokenAndReflectionDoes() throws Exception {
        int port = serve(tokenServer("one"));
        ManagedChannel anonymous = channel(trusting(Map.of(), authority), port);

        assertThat(HealthGrpc.newBlockingStub(anonymous).check(HealthCheckRequest.getDefaultInstance()).getStatus())
                .isEqualTo(HealthCheckResponse.ServingStatus.SERVING);
        StatusRuntimeException failed = catchThrowableOfType(StatusRuntimeException.class,
                () -> services(anonymous));
        assertThat(failed.getStatus().getCode()).isEqualTo(Status.Code.UNAUTHENTICATED);
        assertThat(services(channel(caller("one"), port)).getListServicesResponse().getServiceList())
                .extracting(service -> service.getName())
                .contains("ai.pipestream.integration.v1.ConnectorService", "grpc.health.v1.Health");
    }

    /** Asks the reflection service for the names of the services. */
    private static ServerReflectionResponse services(ManagedChannel channel) {
        return ClientCalls.blockingServerStreamingCall(channel, ServerReflectionGrpc
                .getServerReflectionInfoMethod(), CallOptions.DEFAULT.withDeadlineAfter(20, TimeUnit.SECONDS),
                ServerReflectionRequest.newBuilder().setListServices("").build()).next();
    }

    @Test
    void aChannelSendsItsTokenOnEveryCallAndNoneWhenNoneIsConfigured() throws Exception {
        int port = serve(Map.of(GrpcTransport.ENV_SECURITY, "plaintext"));
        Map<String, String> plaintext = Map.of(GrpcTransport.ENV_SECURITY, "plaintext");

        probe(plaintext, port);
        probe(with(plaintext, GrpcTransport.ENV_AUTH_TOKENS, "accepted-not-sent"), port);
        probe(with(plaintext, GrpcTransport.ENV_CALL_TOKEN, "mine"), port);

        assertThat(authorizations).containsExactly(Optional.empty(), Optional.empty(), Optional.of("Bearer mine"));
    }

    @Test
    void aServerThatRequiresClientCertificatesServesOnlyThoseItsAuthoritySigned() throws Exception {
        int port = serve(with(trusting(presenting(server), authority), GrpcTransport.ENV_TLS_CLIENT_AUTH, "require"));

        assertThat(probe(trusting(presenting(client), authority), port)).isTrue();
        assertThat(refused(trusting(Map.of(), authority), port).getCode()).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(refused(trusting(presenting(stranger.issue("client")), authority), port).getCode())
                .isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(refused(caller("one"), port).getCode()).isEqualTo(Status.Code.UNAVAILABLE);
    }

    @Test
    void aServerWithTokensAndClientCertificatesNeedsBoth() throws Exception {
        int port = serve(with(trusting(tokenServer("one"), authority), GrpcTransport.ENV_TLS_CLIENT_AUTH,
                "require"));
        Map<String, String> certified = trusting(presenting(client), authority);

        assertThat(probe(with(certified, GrpcTransport.ENV_CALL_TOKEN, "one"), port)).isTrue();
        assertThat(refused(certified, port).getCode()).isEqualTo(Status.Code.UNAUTHENTICATED);
        assertThat(refused(caller("one"), port).getCode()).isEqualTo(Status.Code.UNAVAILABLE);
    }
}
