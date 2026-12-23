package ai.pipestream.server;

import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.rpc.ErrorInfo;
import io.grpc.ChannelCredentials;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.InsecureServerCredentials;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.ServerBuilder;
import io.grpc.ServerCredentials;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.TlsChannelCredentials;
import io.grpc.TlsServerCredentials;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.MetadataUtils;
import java.security.GeneralSecurityException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;

/**
 * Builds every gRPC server and channel of a process, so they share one
 * transport configuration, read once from the environment.
 *
 * <p>Servers and channels use TLS unless {@value #ENV_SECURITY} is
 * {@code plaintext}. Under TLS a server presents the certificate of
 * {@value #ENV_TLS_CERT_FILE} and {@value #ENV_TLS_KEY_FILE}, and is built
 * only when it authenticates its callers: by the bearer tokens of
 * {@value #ENV_AUTH_TOKENS}, by a client certificate with
 * {@value #ENV_TLS_CLIENT_AUTH}{@code =require}, or by both. A channel
 * verifies the server it calls against {@value #ENV_TLS_TRUST_FILE}, for the
 * host of its target, and presents the process's certificate when it has one.
 *
 * <p>A server with tokens ends every call that carries none of them with
 * UNAUTHENTICATED and the reason {@value #CALLER_UNAUTHENTICATED} before its
 * handler starts, except those to
 * {@code grpc.health.v1.Health}; interceptors added to the builder run before
 * that check, and those added to a service after it. A channel sends
 * {@value #ENV_CALL_TOKEN} on every call.
 *
 * <p>A server or channel accepts messages of up to
 * {@value #ENV_MAX_MESSAGE_BYTES} bytes, and a channel tells the server it
 * calls that limit in the request header {@link #MAX_MESSAGE_BYTES}.
 */
public final class GrpcTransport {

    /**
     * The largest message, in bytes, a server or channel of the process
     * accepts; unset = {@link Integer#MAX_VALUE}, the largest gRPC carries.
     */
    public static final String ENV_MAX_MESSAGE_BYTES = "GRPC_MAX_MESSAGE_BYTES";

    /** {@code tls} or {@code plaintext}; unset = {@code tls}. The TLS files are read under {@code tls} only. */
    public static final String ENV_SECURITY = "GRPC_SECURITY";

    /** The PEM certificate chain the process presents, its own certificate first; a server needs it under TLS. */
    public static final String ENV_TLS_CERT_FILE = "GRPC_TLS_CERT_FILE";

    /** The PEM private key of that certificate, unencrypted PKCS#8. */
    public static final String ENV_TLS_KEY_FILE = "GRPC_TLS_KEY_FILE";

    /**
     * The PEM certificates of the authorities that sign the process's peers:
     * the servers its channels call (unset = the JVM's default trust) and the
     * callers of its servers. Needed under TLS with {@value #ENV_CALL_TOKEN}.
     */
    public static final String ENV_TLS_TRUST_FILE = "GRPC_TLS_TRUST_FILE";

    /**
     * {@code none}, the default, or {@code require}: a server then accepts
     * only callers with a certificate signed by an authority of
     * {@value #ENV_TLS_TRUST_FILE}, which must be set.
     */
    public static final String ENV_TLS_CLIENT_AUTH = "GRPC_TLS_CLIENT_AUTH";

    /** The comma-separated bearer tokens a server accepts; unset = it asks for none. */
    public static final String ENV_AUTH_TOKENS = "GRPC_AUTH_TOKENS";

    /**
     * The bearer token the process's channels send on every call; unset =
     * they send none. Under TLS it needs {@value #ENV_TLS_TRUST_FILE}, which
     * decides the servers that receive it.
     */
    public static final String ENV_CALL_TOKEN = "GRPC_CALL_TOKEN";

    /** Reason of a call a server refused because it does not accept the caller's token. */
    public static final String CALLER_UNAUTHENTICATED = "CALLER_UNAUTHENTICATED";

    /** Request header holding the largest message the caller accepts, in bytes, as a decimal number. */
    public static final Metadata.Key<String> MAX_MESSAGE_BYTES =
            Metadata.Key.of("pipestream-max-message-bytes", Metadata.ASCII_STRING_MARSHALLER);

    /**
     * What the gRPC libraries say in the RESOURCE_EXHAUSTED status of a
     * message over a limit, received or sent; the status has no other marker.
     */
    private static final List<String> TOO_LARGE = List.of(
            // grpc-java
            "gRPC message exceeds maximum size",
            "message too large ",
            // the C core (C++, Python, Ruby), grpc-go and grpc-js
            "message larger than max",
            // grpc-go, compressed messages
            "message after decompression larger than max",
            // grpc-js, compressed and sent messages
            "message that decompresses to a size larger than",
            "send message with a size larger than",
            // grpc-dotnet
            "message exceeds the maximum configured message size",
            // grpc-swift
            "Message has exceeded the configured maximum payload size",
            "Message is too large to decompress",
            // connect-go
            "is larger than configured max",
            "exceeds sendMaxBytes");

    private static final String TLS = "tls";
    private static final String PLAINTEXT = "plaintext";
    private static final String REQUIRE = "require";
    private static final String NONE = "none";

    private final int maxMessageBytes;
    private final boolean tls;
    private final boolean clientCertificates;
    private final KeyManager[] identity;
    private final TrustManager[] trust;
    private final BearerTokens accepted;
    private final String callToken;

    private GrpcTransport(Map<String, String> env) {
        maxMessageBytes = maxMessageBytes(env.get(ENV_MAX_MESSAGE_BYTES));
        tls = choice(env, ENV_SECURITY, TLS, PLAINTEXT).equals(TLS);
        clientCertificates = choice(env, ENV_TLS_CLIENT_AUTH, NONE, REQUIRE).equals(REQUIRE);
        accepted = BearerTokens.from(env, ENV_AUTH_TOKENS);
        String token = value(env, ENV_CALL_TOKEN);
        callToken = token.isEmpty() ? "" : BearerTokens.checked(ENV_CALL_TOKEN, token);
        if (!tls) {
            if (clientCertificates) {
                throw new IllegalArgumentException(ENV_TLS_CLIENT_AUTH + "=" + REQUIRE + " needs " + ENV_SECURITY
                        + "=" + TLS);
            }
            identity = new KeyManager[0];
            trust = new TrustManager[0];
            return;
        }
        String cert = value(env, ENV_TLS_CERT_FILE);
        String key = value(env, ENV_TLS_KEY_FILE);
        if (cert.isEmpty() != key.isEmpty()) {
            throw new IllegalArgumentException(ENV_TLS_CERT_FILE + " and " + ENV_TLS_KEY_FILE
                    + " must be set together; " + (cert.isEmpty() ? ENV_TLS_CERT_FILE : ENV_TLS_KEY_FILE)
                    + " is not set");
        }
        identity = cert.isEmpty() ? new KeyManager[0]
                : TlsFiles.identity(ENV_TLS_CERT_FILE, cert, ENV_TLS_KEY_FILE, key);
        String authorities = value(env, ENV_TLS_TRUST_FILE);
        if (clientCertificates && authorities.isEmpty()) {
            throw new IllegalArgumentException(ENV_TLS_CLIENT_AUTH + "=" + REQUIRE + " needs " + ENV_TLS_TRUST_FILE
                    + ", the authorities that sign the callers' certificates");
        }
        if (!callToken.isEmpty() && authorities.isEmpty()) {
            throw new IllegalArgumentException(ENV_CALL_TOKEN + " needs " + ENV_TLS_TRUST_FILE
                    + ", the authorities that sign the servers the token is sent to");
        }
        trust = authorities.isEmpty() ? new TrustManager[0] : TlsFiles.trust(ENV_TLS_TRUST_FILE, authorities);
    }

    /**
     * Reads the configuration from environment variables. A blank variable is unset.
     *
     * @param env the environment
     * @return the transport
     * @throws IllegalArgumentException when a variable holds a value it does
     *     not take, needs another that is not set, or names a file that cannot
     *     be read or used; the message names the variable and holds no token
     *     or key
     */
    public static GrpcTransport from(Map<String, String> env) {
        return new GrpcTransport(env);
    }

    private static String value(Map<String, String> env, String variable) {
        return env.getOrDefault(variable, "").strip();
    }

    /** The variable's value, which is one of two; the first when it is unset. */
    private static String choice(Map<String, String> env, String variable, String first, String second) {
        String value = value(env, variable);
        if (value.isEmpty()) {
            return first;
        }
        if (value.equals(first) || value.equals(second)) {
            return value;
        }
        throw new IllegalArgumentException(variable + " must be " + first + " or " + second + ", not \"" + value
                + "\"");
    }

    private static int maxMessageBytes(String value) {
        if (value == null || value.isBlank()) {
            return Integer.MAX_VALUE;
        }
        try {
            int bytes = Integer.parseInt(value.strip());
            if (bytes >= 1) {
                return bytes;
            }
        } catch (NumberFormatException e) {
            throw refused(value, e);
        }
        throw refused(value, null);
    }

    private static IllegalArgumentException refused(String value, NumberFormatException cause) {
        return new IllegalArgumentException(ENV_MAX_MESSAGE_BYTES + " must be a whole number from 1 to "
                + Integer.MAX_VALUE + ", not \"" + value + "\"", cause);
    }

    /**
     * The largest message a server or channel accepts.
     *
     * @return the limit in bytes
     */
    public int maxMessageBytes() {
        return maxMessageBytes;
    }

    /**
     * Starts the configuration of a server that authenticates its callers as configured.
     *
     * @param port the listen port; {@code 0} picks a free one
     * @return a builder with the transport's credentials, token check and message limit set
     * @throws IllegalArgumentException under TLS, when the process has no
     *     certificate or no way to authenticate its callers
     */
    public ServerBuilder<?> server(int port) {
        ServerBuilder<?> server = Grpc.newServerBuilderForPort(port, serverCredentials())
                .maxInboundMessageSize(maxMessageBytes);
        return accepted.isEmpty() ? server : server.intercept(new CallerCheck(accepted));
    }

    private ServerCredentials serverCredentials() {
        if (!tls) {
            return InsecureServerCredentials.create();
        }
        needIdentity();
        if (!clientCertificates && accepted.isEmpty()) {
            throw new IllegalArgumentException("a gRPC server under " + ENV_SECURITY + "=" + TLS
                    + " (the default) must authenticate its callers: set " + ENV_AUTH_TOKENS + ", or "
                    + ENV_TLS_CLIENT_AUTH + "=" + REQUIRE);
        }
        TlsServerCredentials.Builder credentials = TlsServerCredentials.newBuilder().keyManager(identity);
        if (clientCertificates) {
            credentials.clientAuth(TlsServerCredentials.ClientAuth.REQUIRE).trustManager(trust);
        }
        return credentials.build();
    }

    private void needIdentity() {
        if (identity.length == 0) {
            throw new IllegalArgumentException("a server under " + ENV_SECURITY + "=" + TLS + " (the default) needs "
                    + ENV_TLS_CERT_FILE + " and " + ENV_TLS_KEY_FILE);
        }
    }

    /**
     * The TLS context of a server of the process that does not speak gRPC. It
     * presents the process's certificate and asks callers for none.
     *
     * @return the context, or empty under {@code plaintext}
     * @throws IllegalArgumentException under TLS, when the process has no certificate
     */
    public Optional<SSLContext> httpsContext() {
        if (!tls) {
            return Optional.empty();
        }
        needIdentity();
        try {
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(identity, null, null);
            return Optional.of(context);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("the JVM offers no TLS", e);
        }
    }

    /**
     * Starts the configuration of a channel.
     *
     * @param target a gRPC target, such as {@code host:port}; under TLS the
     *     server's certificate must name its host
     * @return a builder with the transport's credentials and message limit set,
     *     and the limit and the process's call token sent on every call
     */
    public ManagedChannelBuilder<?> channel(String target) {
        Metadata headers = new Metadata();
        headers.put(MAX_MESSAGE_BYTES, Integer.toString(maxMessageBytes));
        if (!callToken.isEmpty()) {
            headers.put(CallerCheck.AUTHORIZATION, BearerTokens.header(callToken));
        }
        return Grpc.newChannelBuilder(target, channelCredentials())
                .maxInboundMessageSize(maxMessageBytes)
                .intercept(MetadataUtils.newAttachHeadersInterceptor(headers));
    }

    private ChannelCredentials channelCredentials() {
        if (!tls) {
            return InsecureChannelCredentials.create();
        }
        TlsChannelCredentials.Builder credentials = TlsChannelCredentials.newBuilder();
        if (identity.length > 0) {
            credentials.keyManager(identity);
        }
        if (trust.length > 0) {
            credentials.trustManager(trust);
        }
        return credentials.build();
    }

    /**
     * True when a call failed because a message was larger than its receiver
     * accepts or its sender may send. Sending the same message again fails
     * the same way.
     *
     * @param status the status the call ended with
     * @return whether it is RESOURCE_EXHAUSTED with the text grpc-java, the
     *     gRPC C core (C++, Python, Ruby), grpc-go, grpc-js, grpc-dotnet,
     *     grpc-swift or connect-go gives a message over the limit
     */
    public static boolean messageTooLarge(Status status) {
        String description = status.getDescription();
        return status.getCode() == Status.Code.RESOURCE_EXHAUSTED && description != null
                && TOO_LARGE.stream().anyMatch(description::contains);
    }

    /**
     * True when a server refused a call because it does not accept the
     * caller's token. What was sent is not at fault: the same call succeeds
     * once the two processes are configured with the same token.
     *
     * @param failure what the call ended with
     * @return whether it is UNAUTHENTICATED with the reason {@value #CALLER_UNAUTHENTICATED}
     */
    public static boolean callerRefused(StatusRuntimeException failure) {
        com.google.rpc.Status status = StatusProto.fromThrowable(failure);
        if (status == null || status.getCode() != Status.Code.UNAUTHENTICATED.value()) {
            return false;
        }
        for (Any detail : status.getDetailsList()) {
            try {
                if (detail.is(ErrorInfo.class)
                        && detail.unpack(ErrorInfo.class).getReason().equals(CALLER_UNAUTHENTICATED)) {
                    return true;
                }
            } catch (InvalidProtocolBufferException e) {
                return false;
            }
        }
        return false;
    }

    /**
     * The settings with every secret left out.
     *
     * @return the security, what callers are asked for, whether a call token is set, and the message limit
     */
    @Override
    public String toString() {
        return "GrpcTransport[security=" + (tls ? TLS : PLAINTEXT) + ", certificate=" + (identity.length > 0)
                + ", clientAuth=" + (clientCertificates ? REQUIRE : NONE) + ", accepts=" + accepted
                + ", callToken=" + !callToken.isEmpty() + ", maxMessageBytes=" + maxMessageBytes + "]";
    }
}
