package ai.pipestream.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import ai.pipestream.integration.v1.ConnectionContext;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.ProbeRequest;
import ai.pipestream.integration.v1.ProbeResponse;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The setting of the message limit, and what it does to servers and channels on real ports, without and with TLS. */
class GrpcTransportTest {

    private static final int FIVE_MIB = 5 * 1024 * 1024;

    private final List<AutoCloseable> open = new ArrayList<>();
    private final List<String> headers = new CopyOnWriteArrayList<>();

    @AfterEach
    void stop() throws Exception {
        for (AutoCloseable closeable : open.reversed()) {
            closeable.close();
        }
    }

    private static GrpcTransport limit(String value) {
        return GrpcTransport.from(Map.of(GrpcTransport.ENV_SECURITY, "plaintext",
                GrpcTransport.ENV_MAX_MESSAGE_BYTES, value));
    }

    private static GrpcTransport unlimited() {
        return GrpcTransport.from(Map.of(GrpcTransport.ENV_SECURITY, "plaintext"));
    }

    @Test
    void withNoSettingTheLimitIsTheLargestMessageGrpcCarries() {
        assertThat(unlimited().maxMessageBytes()).isEqualTo(Integer.MAX_VALUE);
        assertThat(limit("  ").maxMessageBytes()).isEqualTo(Integer.MAX_VALUE);
    }

    @Test
    void aWholeNumberOfBytesIsTheLimit() {
        assertThat(limit(" 1048576 ").maxMessageBytes()).isEqualTo(1_048_576);
        assertThat(limit("1").maxMessageBytes()).isEqualTo(1);
        assertThat(limit("2147483647").maxMessageBytes()).isEqualTo(Integer.MAX_VALUE);
    }

    @ParameterizedTest
    @ValueSource(strings = {"4MiB", "1.5", "0", "-1", "2147483648", "99999999999999999999"})
    void anyOtherValueIsRefusedNamingTheVariable(String value) {
        assertThatThrownBy(() -> limit(value)).isInstanceOf(IllegalArgumentException.class)
                .hasMessage("GRPC_MAX_MESSAGE_BYTES must be a whole number from 1 to 2147483647, not \"" + value
                        + "\"");
    }

    @Test
    void messagesOverGrpcsOwnDefaultPassBothWaysWhenNoLimitIsSet() throws Exception {
        assertFiveMibPassesBothWays(unlimited());
    }

    @Test
    void messagesOverGrpcsOwnDefaultPassBothWaysUnderTls(@TempDir Path dir) throws Exception {
        TestAuthority authority = TestAuthority.in(dir);
        TestAuthority.Identity identity = authority.issue("connector");
        assertFiveMibPassesBothWays(GrpcTransport.from(Map.of(
                GrpcTransport.ENV_TLS_CERT_FILE, identity.certificate().toString(),
                GrpcTransport.ENV_TLS_KEY_FILE, identity.key().toString(),
                GrpcTransport.ENV_TLS_TRUST_FILE, authority.certificate().toString(),
                GrpcTransport.ENV_AUTH_TOKENS, "one", GrpcTransport.ENV_CALL_TOKEN, "one")));
    }

    private void assertFiveMibPassesBothWays(GrpcTransport transport) throws Exception {
        ConnectorServiceGrpc.ConnectorServiceBlockingStub connector = connector(transport, transport, FIVE_MIB);

        ProbeResponse answer = connector.probe(request(FIVE_MIB));

        assertThat(answer.getIdentity()).hasSize(FIVE_MIB);
        assertThat(answer.getErrorMessage()).isEqualTo(Integer.toString(FIVE_MIB));
    }

    @Test
    void aChannelTellsTheServerTheLargestMessageItAccepts() throws Exception {
        connector(limit("5000"), unlimited(), 1).probe(request(1));
        connector(unlimited(), unlimited(), 1).probe(request(1));

        assertThat(headers).containsExactly("5000", "2147483647");
        assertThat(GrpcTransport.MAX_MESSAGE_BYTES.name()).isEqualTo("pipestream-max-message-bytes");
    }

    /** Pins the text the grpc-java in use gives the failure, the only mark it has. */
    @Test
    void aMessageOverTheReceiversLimitFailsWithTheStatusMessageTooLargeRecognises() throws Exception {
        GrpcTransport small = limit("1000");

        Status overChannel = failure(connector(small, unlimited(), 2000), 1);
        Status overServer = failure(connector(unlimited(), small, 1), 2000);

        assertThat(overChannel.getDescription()).startsWith("gRPC message exceeds maximum size 1000: ");
        assertThat(overServer.getDescription()).startsWith("gRPC message exceeds maximum size 1000: ");
        assertThat(GrpcTransport.messageTooLarge(overChannel)).isTrue();
        assertThat(GrpcTransport.messageTooLarge(overServer)).isTrue();
    }

    /** The texts as each library's source writes them. */
    @ParameterizedTest
    @ValueSource(strings = {
            // grpc-java 1.86.0
            "gRPC message exceeds maximum size 4194304: 5000000",
            "Decompressed gRPC message exceeds maximum size 4194304",
            "message too large 5000000 > 4194304",
            // gRPC C core 1.86.1
            "SERVER: Received message larger than max (5000000 vs. 4194304)",
            "CLIENT: Received message larger than max (5000000 vs. 4194304)",
            "CLIENT: Sent message larger than max (5000000 vs. 4194304)",
            "Decompressed message larger than max",
            // grpc-go 1.86.0
            "grpc: received message larger than max (5000000 vs. 4194304)",
            "grpc: received message larger than max length allowed on current machine (4294967295 vs. 2147483647)",
            "grpc: message after decompression larger than max (5000000 vs. 4194304)",
            "grpc: received message after decompression larger than max 4194304",
            "trying to send message larger than max (5000000 vs. 4194304)",
            // grpc-js 1.14.7
            "Received message larger than max (5000000 vs 4194304)",
            "Received message that decompresses to a size larger than 4194304",
            "Sent message larger than max (5000000 vs. 4194304)",
            "Attempted to send message with a size larger than 4194304",
            // grpc-dotnet 2.85.0
            "Received message exceeds the maximum configured message size.",
            "Sending message exceeds the maximum configured message size.",
            // grpc-swift-nio-transport 2.13.3
            "Message has exceeded the configured maximum payload size (max: 4194304, actual: 5000000)",
            "Message is too large to decompress.",
            // connect-go 2.2.0
            "message size 5000000 is larger than configured max 4194304",
            "message is larger than configured max 4194304",
            "message size 5000000 exceeds sendMaxBytes 4194304",
            "compressed message size 5000000 exceeds sendMaxBytes 4194304"})
    void theTextsOfEveryLibraryAreRecognisedUnderResourceExhaustedAlone(String text) {
        assertThat(GrpcTransport.messageTooLarge(Status.RESOURCE_EXHAUSTED.withDescription(text))).isTrue();
        assertThat(GrpcTransport.messageTooLarge(Status.INTERNAL.withDescription(text))).isFalse();
        assertThat(GrpcTransport.messageTooLarge(Status.UNAVAILABLE.withDescription(text))).isFalse();
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "rate limited", "Bandwidth exhausted or memory limit exceeded",
            "too many requests: 120 is over the limit of 100 per second", "the watcher fell 1000 mutations behind"})
    void whatElseIsExhaustedIsNotAMessageThatIsTooLarge(String text) {
        assertThat(GrpcTransport.messageTooLarge(Status.RESOURCE_EXHAUSTED.withDescription(text))).isFalse();
    }

    @Test
    void aStatusWithNoTextIsNotAMessageThatIsTooLarge() {
        assertThat(GrpcTransport.messageTooLarge(Status.RESOURCE_EXHAUSTED)).isFalse();
    }

    private static Status failure(ConnectorServiceGrpc.ConnectorServiceBlockingStub connector, int requestSize) {
        return catchThrowableOfType(StatusRuntimeException.class, () -> connector.probe(request(requestSize)))
                .getStatus();
    }

    private static ProbeRequest request(int size) {
        return ProbeRequest.newBuilder().setConnection(ConnectionContext.newBuilder()
                .setConnectionId("c".repeat(size))).build();
    }

    /** A connector on a port of its own whose probe answers an identity of {@code answerSize} characters. */
    private ConnectorServiceGrpc.ConnectorServiceBlockingStub connector(GrpcTransport client, GrpcTransport server,
            int answerSize) throws Exception {
        Server started = server.server(0).intercept(new ServerInterceptor() {
            @Override
            public <Q, R> ServerCall.Listener<Q> interceptCall(ServerCall<Q, R> call, Metadata metadata,
                    ServerCallHandler<Q, R> next) {
                headers.add(metadata.get(GrpcTransport.MAX_MESSAGE_BYTES));
                return next.startCall(call, metadata);
            }
        }).addService(new ConnectorServiceGrpc.ConnectorServiceImplBase() {
            @Override
            public void probe(ProbeRequest request, StreamObserver<ProbeResponse> observer) {
                observer.onNext(ProbeResponse.newBuilder().setIdentity("i".repeat(answerSize))
                        .setErrorMessage(Integer.toString(request.getConnection().getConnectionId().length()))
                        .build());
                observer.onCompleted();
            }
        }).build().start();
        open.add(() -> started.shutdownNow().awaitTermination(5, TimeUnit.SECONDS));
        ManagedChannel channel = client.channel("localhost:" + started.getPort()).build();
        open.add(() -> channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS));
        return ConnectorServiceGrpc.newBlockingStub(channel);
    }
}
