package ai.pipestream.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** What the security settings take, what they refuse, and that no secret shows in a message. */
class GrpcTransportSettingsTest {

    private static final String TOKEN = "s3cret-token";

    @TempDir
    static Path dir;

    private static TestAuthority authority;
    private static TestAuthority.Identity identity;

    @BeforeAll
    static void certificates() throws Exception {
        authority = TestAuthority.in(dir);
        identity = authority.issue("process");
    }

    /** The settings of a process with a certificate, changed by pairs of variable and value; "" unsets one. */
    private static Map<String, String> tls(String... changes) {
        Map<String, String> env = new HashMap<>(Map.of(
                GrpcTransport.ENV_TLS_CERT_FILE, identity.certificate().toString(),
                GrpcTransport.ENV_TLS_KEY_FILE, identity.key().toString()));
        for (int i = 0; i < changes.length; i += 2) {
            env.put(changes[i], changes[i + 1]);
        }
        return env;
    }

    private static String refusal(Map<String, String> env) {
        return checked(catchThrowableOfType(IllegalArgumentException.class, () -> GrpcTransport.from(env)));
    }

    private static String serverRefusal(Map<String, String> env) {
        GrpcTransport transport = GrpcTransport.from(env);
        return checked(catchThrowableOfType(IllegalArgumentException.class, () -> transport.server(0)));
    }

    /** The refusal's message, once neither it nor its causes hold the token or the private key. */
    private static String checked(IllegalArgumentException refused) {
        assertThat(refused).isNotNull();
        StringWriter trace = new StringWriter();
        refused.printStackTrace(new PrintWriter(trace));
        assertThat(trace.toString()).doesNotContain(TOKEN);
        keyLines().forEach(line -> assertThat(trace.toString()).doesNotContain(line));
        return refused.getMessage();
    }

    private static List<String> keyLines() {
        try {
            List<String> lines = Files.readAllLines(identity.key());
            return lines.subList(1, lines.size() - 1);
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    private static String file(String name, String content) throws Exception {
        return Files.writeString(dir.resolve(name), content).toString();
    }

    @Test
    void withNoSettingTheTransportIsTlsAsksCallersForNothingAndSendsNoToken() {
        assertThat(GrpcTransport.from(Map.of())).hasToString("GrpcTransport[security=tls, certificate=false,"
                + " clientAuth=none, accepts=0 bearer token(s), callToken=false, maxMessageBytes=2147483647]");
        assertThat(GrpcTransport.from(Map.of(GrpcTransport.ENV_SECURITY, " ", GrpcTransport.ENV_AUTH_TOKENS, "",
                GrpcTransport.ENV_CALL_TOKEN, " ", GrpcTransport.ENV_TLS_CLIENT_AUTH, "",
                GrpcTransport.ENV_TLS_TRUST_FILE, ""))).hasToString(GrpcTransport.from(Map.of()).toString());
    }

    @Test
    void toStringNamesWhatIsSetAndNoSecret() {
        String text = GrpcTransport.from(tls(GrpcTransport.ENV_AUTH_TOKENS, TOKEN + ", other",
                GrpcTransport.ENV_CALL_TOKEN, TOKEN, GrpcTransport.ENV_TLS_CLIENT_AUTH, "require",
                GrpcTransport.ENV_TLS_TRUST_FILE, authority.certificate().toString())).toString();

        assertThat(text).isEqualTo("GrpcTransport[security=tls, certificate=true, clientAuth=require,"
                + " accepts=2 bearer token(s), callToken=true, maxMessageBytes=2147483647]");
    }

    @ParameterizedTest
    @CsvSource({"GRPC_SECURITY,TLS,tls or plaintext", "GRPC_SECURITY,none,tls or plaintext",
            "GRPC_TLS_CLIENT_AUTH,optional,none or require", "GRPC_TLS_CLIENT_AUTH,true,none or require"})
    void aValueOutsideTheListIsRefused(String variable, String value, String expected) {
        assertThat(refusal(Map.of(variable, value)))
                .isEqualTo(variable + " must be " + expected + ", not \"" + value + "\"");
    }

    @ParameterizedTest
    @ValueSource(strings = {"GRPC_TLS_CERT_FILE", "GRPC_TLS_KEY_FILE", "GRPC_TLS_TRUST_FILE"})
    void aFileThatIsMissingOrHoldsNoPemOfItsKindIsRefused(String variable) throws Exception {
        String missing = dir.resolve("missing.pem").toString();
        assertThat(refusal(tls(variable, missing))).startsWith(variable + ": " + missing + " cannot be read: ");

        String text = file("text.pem", "not a PEM file");
        assertThat(refusal(tls(variable, text))).startsWith(variable + ": " + text + " holds no ");

        String broken = file("broken.pem", "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"
                + "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n");
        assertThat(refusal(tls(variable, broken))).startsWith(variable + ": " + broken + " holds no usable ");
    }

    @ParameterizedTest
    @ValueSource(strings = {"GRPC_TLS_CERT_FILE", "GRPC_TLS_KEY_FILE", "GRPC_TLS_TRUST_FILE"})
    void aVariableHoldingPemInsteadOfAFileNameIsRefusedWithoutShowingIt(String variable) throws Exception {
        assertThat(refusal(tls(variable, Files.readString(identity.key()))))
                .isEqualTo(variable + " must name a PEM file, not hold its content");
    }

    @Test
    void aPrivateKeyFileInPlaceOfTheCertificateIsRefusedWithoutShowingIt() {
        assertThat(refusal(tls(GrpcTransport.ENV_TLS_CERT_FILE, identity.key().toString())))
                .startsWith("GRPC_TLS_CERT_FILE: ");
    }

    @Test
    void aCertificateAndAKeyMustBeSetTogetherAndBelongTogether() throws Exception {
        assertThat(refusal(tls(GrpcTransport.ENV_TLS_KEY_FILE, "")))
                .isEqualTo("GRPC_TLS_CERT_FILE and GRPC_TLS_KEY_FILE must be set together; GRPC_TLS_KEY_FILE is not"
                        + " set");
        assertThat(refusal(tls(GrpcTransport.ENV_TLS_CERT_FILE, ""))).endsWith("GRPC_TLS_CERT_FILE is not set");
        String other = authority.issue("other").key().toString();
        assertThat(refusal(tls(GrpcTransport.ENV_TLS_KEY_FILE, other)))
                .isEqualTo("GRPC_TLS_KEY_FILE: " + other + " is not the private key of the process's certificate");
        String shuffled = file("shuffled.pem", Files.readString(identity.certificate())
                + Files.readString(authority.issue("third").certificate()));
        assertThat(refusal(tls(GrpcTransport.ENV_TLS_CERT_FILE, shuffled))).startsWith("GRPC_TLS_CERT_FILE: ");
    }

    @Test
    void aTlsServerNeedsACertificateAndAWayToAuthenticateItsCallers() {
        assertThat(serverRefusal(Map.of())).contains("GRPC_TLS_CERT_FILE", "GRPC_TLS_KEY_FILE");
        assertThat(serverRefusal(Map.of(GrpcTransport.ENV_AUTH_TOKENS, TOKEN))).contains("GRPC_TLS_CERT_FILE");
        assertThat(serverRefusal(tls())).contains("GRPC_AUTH_TOKENS", "GRPC_TLS_CLIENT_AUTH=require");

        assertThat(GrpcTransport.from(tls(GrpcTransport.ENV_AUTH_TOKENS, TOKEN)).server(0)).isNotNull();
        assertThat(GrpcTransport.from(tls(GrpcTransport.ENV_TLS_CLIENT_AUTH, "require",
                GrpcTransport.ENV_TLS_TRUST_FILE, authority.certificate().toString())).server(0)).isNotNull();
        assertThat(GrpcTransport.from(Map.of(GrpcTransport.ENV_SECURITY, "plaintext")).server(0)).isNotNull();
    }

    @Test
    void clientCertificatesNeedATrustFileAndTls() {
        assertThat(refusal(tls(GrpcTransport.ENV_TLS_CLIENT_AUTH, "require")))
                .contains("GRPC_TLS_CLIENT_AUTH=require", "GRPC_TLS_TRUST_FILE");
        assertThat(refusal(tls(GrpcTransport.ENV_TLS_CLIENT_AUTH, "require", GrpcTransport.ENV_SECURITY,
                "plaintext"))).isEqualTo("GRPC_TLS_CLIENT_AUTH=require needs GRPC_SECURITY=tls");
    }

    @Test
    void aCallTokenUnderTlsNeedsATrustFile() {
        String message = "GRPC_CALL_TOKEN needs GRPC_TLS_TRUST_FILE, the authorities that sign the servers the"
                + " token is sent to";
        assertThat(refusal(Map.of(GrpcTransport.ENV_CALL_TOKEN, TOKEN))).isEqualTo(message);
        assertThat(refusal(tls(GrpcTransport.ENV_CALL_TOKEN, TOKEN, GrpcTransport.ENV_SECURITY, "tls",
                GrpcTransport.ENV_TLS_TRUST_FILE, " "))).isEqualTo(message);

        assertThat(GrpcTransport.from(Map.of(GrpcTransport.ENV_CALL_TOKEN, TOKEN, GrpcTransport.ENV_TLS_TRUST_FILE,
                authority.certificate().toString())).toString()).contains("callToken=true");
        assertThat(GrpcTransport.from(Map.of(GrpcTransport.ENV_CALL_TOKEN, TOKEN, GrpcTransport.ENV_SECURITY,
                "plaintext")).toString()).contains("callToken=true");
    }

    @ParameterizedTest
    @ValueSource(strings = {TOKEN + ",", "," + TOKEN, TOKEN + ", ,other"})
    void anEmptyTokenIsRefused(String value) {
        assertThat(refusal(Map.of(GrpcTransport.ENV_AUTH_TOKENS, value)))
                .isEqualTo("GRPC_AUTH_TOKENS holds an empty token");
    }

    @Test
    void aTokenAHeaderCannotCarryIsRefusedWithoutShowingIt() {
        assertThat(refusal(Map.of(GrpcTransport.ENV_AUTH_TOKENS, "ok," + TOKEN + " two")))
                .startsWith("GRPC_AUTH_TOKENS holds a token with a character");
        assertThat(refusal(Map.of(GrpcTransport.ENV_CALL_TOKEN, TOKEN + "\u00e9")))
                .startsWith("GRPC_CALL_TOKEN holds a token with a character");
        assertThat(refusal(Map.of(GrpcTransport.ENV_CALL_TOKEN, TOKEN + ",two")))
                .startsWith("GRPC_CALL_TOKEN holds a token with a character");
    }

    @Test
    void httpsIsOfferedUnderTlsAloneAndNeedsTheCertificate() {
        assertThat(GrpcTransport.from(Map.of(GrpcTransport.ENV_SECURITY, "plaintext")).httpsContext()).isEmpty();
        assertThat(GrpcTransport.from(tls()).httpsContext()).isPresent();
        GrpcTransport bare = GrpcTransport.from(Map.of());
        assertThat(checked(catchThrowableOfType(IllegalArgumentException.class, bare::httpsContext)))
                .contains("GRPC_TLS_CERT_FILE", "GRPC_TLS_KEY_FILE");
    }

    @Test
    void onlyTheBearerSchemeWithAnAcceptedTokenIsAccepted() {
        BearerTokens tokens = BearerTokens.from(Map.of("TOKENS", " one , two "), "TOKENS");

        assertThat(tokens.isEmpty()).isFalse();
        assertThat(List.of("Bearer one", "Bearer two")).allMatch(tokens::accepts);
        assertThat(List.of("", "one", "Bearer", "Bearer ", "Bearer  one", "Bearer one ", "Bearer onetwo",
                "Bearer one,two", "Basic one", "Bearer tw\u00f6")).noneMatch(tokens::accepts);
        assertThat(tokens.accepts(null)).isFalse();
        assertThat(BearerTokens.from(Map.of(), "TOKENS").accepts("Bearer ")).isFalse();
    }
}
