package ai.pipestream.integration.entity;

/** A compiled transform that could not be applied to one input. */
final class TransformFailure extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /**
     * Creates the failure.
     *
     * @param message which output and rule failed, and how
     * @param cause what the mapper, the projection or CEL threw; null when there is none
     */
    TransformFailure(String message, Throwable cause) {
        super(message, cause);
    }

    /**
     * Describes a failure with the causes that say what went wrong.
     *
     * @param failure what was thrown
     * @return its message, followed by the message of each cause that adds one
     */
    static String detail(Throwable failure) {
        StringBuilder text = new StringBuilder();
        for (Throwable at = failure; at != null; at = at.getCause()) {
            String message = at.getMessage() == null ? at.getClass().getSimpleName() : at.getMessage();
            if (text.indexOf(message) < 0) {
                text.append(text.isEmpty() ? "" : ": ").append(message);
            }
        }
        return text.toString();
    }
}
