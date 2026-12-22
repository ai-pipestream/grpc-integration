package ai.pipestream.server;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * The bearer tokens a server accepts from its callers. A token is one or more
 * visible ASCII characters without a comma. Tokens are compared in constant
 * time and appear in no message and not in {@link #toString()}.
 */
public final class BearerTokens {

    private static final String SCHEME = "Bearer ";

    private final List<byte[]> accepted;

    private BearerTokens(List<byte[]> accepted) {
        this.accepted = accepted;
    }

    /**
     * Reads the comma-separated tokens of an environment variable.
     *
     * @param env the environment
     * @param variable the variable's name
     * @return the tokens; none when the variable is unset or blank
     * @throws IllegalArgumentException when an entry is empty or holds a character a token cannot have
     */
    public static BearerTokens from(Map<String, String> env, String variable) {
        String value = env.getOrDefault(variable, "").strip();
        List<byte[]> accepted = new ArrayList<>();
        if (!value.isEmpty()) {
            for (String token : TextScan.splitLiteral(value, ",")) {
                accepted.add(checked(variable, token.strip()).getBytes(StandardCharsets.US_ASCII));
            }
        }
        return new BearerTokens(accepted);
    }

    /** The token when it is one, else a refusal that names the variable and not the token. */
    static String checked(String variable, String token) {
        if (token.isEmpty()) {
            throw new IllegalArgumentException(variable + " holds an empty token");
        }
        if (TextScan.runLength(token, 0, c -> c > ' ' && c <= '~' && c != ',') < token.length()) {
            throw new IllegalArgumentException(variable
                    + " holds a token with a character other than visible ASCII, or with a comma");
        }
        return token;
    }

    /** The {@code authorization} header a caller sends a token in. */
    static String header(String token) {
        return SCHEME + token;
    }

    /**
     * Whether no token is configured.
     *
     * @return true when there is none, and {@link #accepts} is always false
     */
    public boolean isEmpty() {
        return accepted.isEmpty();
    }

    /**
     * Checks the {@code authorization} header of a call.
     *
     * @param authorization the header's value, or null when the call has none
     * @return whether it is {@code Bearer} and one of the tokens
     */
    public boolean accepts(String authorization) {
        if (authorization == null || !authorization.startsWith(SCHEME)) {
            return false;
        }
        byte[] presented = authorization.substring(SCHEME.length()).getBytes(StandardCharsets.UTF_8);
        boolean matches = false;
        for (byte[] token : accepted) {
            matches |= MessageDigest.isEqual(presented, token);
        }
        return matches;
    }

    /**
     * How many tokens there are.
     *
     * @return the count, without the tokens
     */
    @Override
    public String toString() {
        return accepted.size() + " bearer token(s)";
    }
}
