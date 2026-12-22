package ai.pipestream.mcp;

import ai.pipestream.server.BearerTokens;
import ai.pipestream.server.GrpcTransport;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import javax.net.ssl.SSLContext;

/**
 * Where the MCP HTTP server listens and which callers it serves.
 *
 * @param host the address or host name to bind
 * @param port the listen port; {@code 0} picks a free one
 * @param https the TLS context HTTPS is served with, or empty for plain HTTP
 * @param tokens the bearer tokens of which every request must carry one; none = requests need none
 */
public record McpHttpSettings(String host, int port, Optional<SSLContext> https, BearerTokens tokens) {

    /** Environment variable for the address or host name to bind. */
    public static final String ENV_HOST = "MCP_HTTP_HOST";
    /** Environment variable for the listen port. */
    public static final String ENV_PORT = "MCP_PORT";
    /** Environment variable for the comma-separated bearer tokens the endpoint accepts. */
    public static final String ENV_AUTH_TOKENS = "MCP_AUTH_TOKENS";
    /** The address bound when {@link #ENV_HOST} is unset: this machine alone reaches it. */
    public static final String DEFAULT_HOST = "127.0.0.1";
    /** Listen port when {@link #ENV_PORT} is unset. */
    public static final int DEFAULT_PORT = 8090;

    /**
     * Checks the settings.
     *
     * @throws IllegalArgumentException when the port is out of range, or HTTPS is served with no tokens
     */
    public McpHttpSettings {
        Objects.requireNonNull(host, "host");
        Objects.requireNonNull(https, "https");
        Objects.requireNonNull(tokens, "tokens");
        if (port < 0 || port > 65_535) {
            throw new IllegalArgumentException(ENV_PORT + " must be a port number from 0 to 65535");
        }
        if (https.isPresent() && tokens.isEmpty()) {
            throw new IllegalArgumentException(ENV_AUTH_TOKENS + " must hold the bearer tokens the MCP endpoint"
                    + " accepts, unless " + GrpcTransport.ENV_SECURITY + "=plaintext");
        }
    }

    /**
     * Reads the settings from environment variables. HTTPS is served with the
     * certificate of the transport, and plain HTTP under
     * {@value GrpcTransport#ENV_SECURITY}{@code =plaintext}.
     *
     * @param env the environment
     * @param transport the process's transport, read from the same environment
     * @return the settings
     * @throws IllegalArgumentException when a variable holds a value the
     *     server cannot use, or when the certificate or the tokens it needs
     *     are not set
     */
    public static McpHttpSettings from(Map<String, String> env, GrpcTransport transport) {
        String host = env.getOrDefault(ENV_HOST, "").strip();
        return new McpHttpSettings(host.isEmpty() ? DEFAULT_HOST : host, port(env.getOrDefault(ENV_PORT, "").strip()),
                transport.httpsContext(), BearerTokens.from(env, ENV_AUTH_TOKENS));
    }

    private static int port(String value) {
        if (value.isEmpty()) {
            return DEFAULT_PORT;
        }
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(ENV_PORT + " must be a whole number, not \"" + value + "\"", e);
        }
    }

    /**
     * The settings with the tokens left out.
     *
     * @return scheme, address and how many tokens are accepted
     */
    @Override
    public String toString() {
        return "McpHttpSettings[" + scheme() + "://" + host + ":" + port + ", accepts=" + tokens + "]";
    }

    /** The scheme of the endpoint's URL. */
    String scheme() {
        return https.isPresent() ? "https" : "http";
    }
}
