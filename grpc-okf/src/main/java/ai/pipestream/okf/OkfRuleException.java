package ai.pipestream.okf;

/** OKF rules that do not load, or that fail on an entity. */
public final class OkfRuleException extends IllegalArgumentException {

    private static final long serialVersionUID = 1L;

    /**
     * Creates the exception.
     *
     * @param message what failed
     */
    public OkfRuleException(String message) {
        super(message);
    }

    /**
     * Creates the exception with its cause.
     *
     * @param message what failed
     * @param cause the cause
     */
    public OkfRuleException(String message, Throwable cause) {
        super(message, cause);
    }
}
