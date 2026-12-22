package ai.pipestream.mcp;

import ai.pipestream.server.GrpcTransport;
import ai.pipestream.server.TestAuthority;
import io.modelcontextprotocol.client.McpClient;
import io.modelcontextprotocol.client.McpSyncClient;
import io.modelcontextprotocol.client.transport.HttpClientStreamableHttpTransport;
import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.spec.McpSchema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.TrustManagerFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/** Who reaches the MCP endpoint: the address it binds, HTTPS and the bearer tokens. */
class McpHttpAccessTest {

    private static final String INITIALIZE = """
            {"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18",
            "capabilities":{},"clientInfo":{"name":"test","version":"1"}}}""";

    @TempDir
    static Path dir;

    private static TestAuthority authority;
    private static Map<String, String> certificate;

    private McpHttpServer server;

    @BeforeAll
    static void certificates() throws Exception {
        authority = TestAuthority.in(dir);
        TestAuthority.Identity identity = authority.issue("mcp");
        certificate = Map.of(GrpcTransport.ENV_TLS_CERT_FILE, identity.certificate().toString(),
                GrpcTransport.ENV_TLS_KEY_FILE, identity.key().toString());
    }

    @AfterEach
    void stop() {
        if (server != null) {
            server.close();
        }
    }

    private static Map<String, String> plaintext(String... settings) {
        return with(Map.of(GrpcTransport.ENV_SECURITY, "plaintext"), settings);
    }

    private static Map<String, String> with(Map<String, String> env, String... settings) {
        Map<String, String> changed = new HashMap<>(env);
        for (int i = 0; i < settings.length; i += 2) {
            changed.put(settings[i], settings[i + 1]);
        }
        return changed;
    }

    private static McpHttpSettings settings(Map<String, String> env) {
        return McpHttpSettings.from(env, GrpcTransport.from(env));
    }

    private void start(Map<String, String> env) throws Exception {
        server = McpHttpServer.start(settings(with(env, McpHttpSettings.ENV_PORT, "0")), "test-mcp",
                List.of(McpServerFeatures.SyncToolSpecification.builder()
                        .tool(McpSchema.Tool.builder("ping", Map.of("type", "object")).description("ping").build())
                        .callHandler((exchange, request) -> McpSchema.CallToolResult.builder()
                                .content(List.of(McpSchema.TextContent.builder("pong").build())).build())
                        .build()));
    }

    /** A client that trusts the test's authority and no other. */
    private static HttpClient.Builder trusting() throws Exception {
        KeyStore trusted = KeyStore.getInstance("PKCS12");
        trusted.load(null, null);
        try (InputStream pem = Files.newInputStream(authority.certificate())) {
            trusted.setCertificateEntry("authority", CertificateFactory.getInstance("X.509").generateCertificate(pem));
        }
        TrustManagerFactory managers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        managers.init(trusted);
        SSLContext tls = SSLContext.getInstance("TLS");
        tls.init(null, managers.getTrustManagers(), null);
        return HttpClient.newBuilder().sslContext(tls);
    }

    private HttpResponse<String> initialize(HttpClient client, String url, String authorization) throws Exception {
        return client.send(request(url, authorization, HttpRequest.BodyPublishers.ofString(INITIALIZE)),
                HttpResponse.BodyHandlers.ofString());
    }

    private static HttpRequest request(String url, String authorization, HttpRequest.BodyPublisher body) {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(20))
                .version(HttpClient.Version.HTTP_1_1).header("Content-Type", "application/json")
                .header("Accept", "application/json, text/event-stream").POST(body);
        if (authorization != null) {
            request.header("Authorization", authorization);
        }
        return request.build();
    }

    private String url(String scheme) {
        return scheme + "://127.0.0.1:" + server.port() + McpHttpServer.ENDPOINT;
    }

    @Test
    void onlyThisMachineReachesTheEndpointUnlessAnotherAddressIsSet() throws Exception {
        start(plaintext());
        assertThat(server.address().getAddress()).isEqualTo(InetAddress.getByName("127.0.0.1"));
        server.close();

        start(plaintext(McpHttpSettings.ENV_HOST, "127.0.0.2"));
        InetSocketAddress bound = server.address();
        assertThat(bound.getAddress()).isEqualTo(InetAddress.getByName("127.0.0.2"));
        try (HttpClient client = HttpClient.newHttpClient()) {
            assertThat(initialize(client, "http://127.0.0.2:" + bound.getPort() + "/mcp", null).statusCode())
                    .isEqualTo(200);
            assertThatThrownBy(() -> initialize(client, url("http"), null)).isInstanceOf(ConnectException.class);
        }
        server.close();

        start(plaintext(McpHttpSettings.ENV_HOST, "0.0.0.0"));
        assertThat(server.address().getAddress().isAnyLocalAddress()).isTrue();
    }

    @Test
    void aRequestNeedsAnAcceptedToken() throws Exception {
        start(plaintext(McpHttpSettings.ENV_AUTH_TOKENS, "old, new"));

        try (HttpClient client = HttpClient.newHttpClient()) {
            for (String refused : new String[] {null, "Bearer wrong", "old", "Basic old", "Bearer old, new"}) {
                HttpResponse<String> answer = initialize(client, url("http"), refused);
                assertThat(answer.statusCode()).as("with %s", refused).isEqualTo(401);
                assertThat(answer.headers().firstValue("WWW-Authenticate")).contains("Bearer");
                assertThat(answer.body()).isEmpty();
            }
            assertThat(initialize(client, "http://127.0.0.1:" + server.port() + "/elsewhere", null).statusCode())
                    .isEqualTo(401);
            assertThat(initialize(client, url("http"), "Bearer old").statusCode()).isEqualTo(200);
            HttpResponse<String> served = initialize(client, url("http"), "Bearer new");
            assertThat(served.statusCode()).isEqualTo(200);
            assertThat(served.body()).contains("\"serverInfo\"");
        }
    }

    @Test
    void aRefusedRequestWithALargeBodyIsAnsweredAndTheNextOneIsServed() throws Exception {
        start(plaintext(McpHttpSettings.ENV_AUTH_TOKENS, "one"));

        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpResponse<String> refused = client.send(request(url("http"), null,
                    HttpRequest.BodyPublishers.ofByteArray(new byte[20 * 1024 * 1024])),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(refused.statusCode()).isEqualTo(401);
            assertThat(initialize(client, url("http"), "Bearer one").statusCode()).isEqualTo(200);
        }
    }

    @Test
    void underTlsTheEndpointIsHttpsWithTheCertificateOfTheProcess() throws Exception {
        start(with(certificate, McpHttpSettings.ENV_AUTH_TOKENS, "one"));

        try (HttpClient client = trusting().build(); HttpClient stranger = HttpClient.newHttpClient()) {
            assertThat(initialize(client, url("https"), null).statusCode()).isEqualTo(401);
            HttpResponse<String> served = initialize(client, url("https"), "Bearer one");
            assertThat(served.statusCode()).isEqualTo(200);
            assertThat(served.sslSession()).isPresent();
            assertThatThrownBy(() -> initialize(stranger, url("https"), "Bearer one"))
                    .isInstanceOf(SSLHandshakeException.class);
            assertThatThrownBy(() -> initialize(client, url("http"), "Bearer one")).isInstanceOf(IOException.class);
        }
    }

    @Test
    void anMcpClientWithATokenListsAndCallsToolsOverHttps() throws Exception {
        start(with(certificate, McpHttpSettings.ENV_AUTH_TOKENS, "one"));
        HttpClientStreamableHttpTransport http = HttpClientStreamableHttpTransport
                .builder("https://127.0.0.1:" + server.port()).endpoint(McpHttpServer.ENDPOINT)
                .clientBuilder(trusting())
                .requestBuilder(HttpRequest.newBuilder().header("Authorization", "Bearer one")).build();

        try (McpSyncClient client = McpClient.sync(http).requestTimeout(Duration.ofSeconds(15)).build()) {
            client.initialize();
            assertThat(client.listTools().tools()).extracting(McpSchema.Tool::name).containsExactly("ping");
            assertThat(client.callTool(McpSchema.CallToolRequest.builder("ping").build()).content())
                    .singleElement().isInstanceOfSatisfying(McpSchema.TextContent.class,
                            text -> assertThat(text.text()).isEqualTo("pong"));
        }
    }

    private static String refusal(Map<String, String> env) {
        return catchThrowableOfType(IllegalArgumentException.class, () -> settings(env)).getMessage();
    }

    @Test
    void underTlsTheServerDoesNotStartWithoutTokensOrACertificate() {
        assertThat(refusal(certificate)).isEqualTo("MCP_AUTH_TOKENS must hold the bearer tokens the MCP endpoint"
                + " accepts, unless GRPC_SECURITY=plaintext");
        assertThat(refusal(with(certificate, McpHttpSettings.ENV_AUTH_TOKENS, " ")))
                .startsWith("MCP_AUTH_TOKENS must hold");
        assertThat(refusal(Map.of(McpHttpSettings.ENV_AUTH_TOKENS, "one")))
                .contains("GRPC_TLS_CERT_FILE", "GRPC_TLS_KEY_FILE");
        assertThat(settings(plaintext()).tokens().isEmpty()).isTrue();
    }

    @Test
    void theSettingsHaveDefaultsAndRefuseWhatTheServerCannotUse() {
        McpHttpSettings defaults = settings(plaintext());
        assertThat(defaults.host()).isEqualTo("127.0.0.1");
        assertThat(defaults.port()).isEqualTo(8090);
        assertThat(defaults.https()).isEmpty();
        assertThat(settings(with(certificate, McpHttpSettings.ENV_AUTH_TOKENS, "s3cret,other",
                McpHttpSettings.ENV_HOST, "0.0.0.0", McpHttpSettings.ENV_PORT, "1"))).hasToString(
                "McpHttpSettings[https://0.0.0.0:1, accepts=2 bearer token(s)]");

        assertThat(refusal(plaintext(McpHttpSettings.ENV_PORT, "ninety")))
                .isEqualTo("MCP_PORT must be a whole number, not \"ninety\"");
        assertThat(refusal(plaintext(McpHttpSettings.ENV_PORT, "70000"))).startsWith("MCP_PORT must be a port");
        assertThat(refusal(plaintext(McpHttpSettings.ENV_AUTH_TOKENS, "s3cret two")))
                .startsWith("MCP_AUTH_TOKENS holds a token").doesNotContain("s3cret");
        assertThatThrownBy(() -> start(plaintext(McpHttpSettings.ENV_HOST, "no-such-host.invalid")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("MCP_HTTP_HOST does not resolve: no-such-host.invalid");
    }
}
