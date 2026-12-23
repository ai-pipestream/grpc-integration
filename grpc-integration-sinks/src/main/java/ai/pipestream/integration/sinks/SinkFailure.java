package ai.pipestream.integration.sinks;

import io.grpc.Status;
import java.io.Serial;

/** A delivery that failed with the status the sink answers it with. */
final class SinkFailure extends Exception {

    @Serial
    private static final long serialVersionUID = 1L;

    private final transient Status status;

    /**
     * Creates a failure.
     *
     * @param status the status answered; its description is the message
     */
    SinkFailure(Status status) {
        super(status.getDescription(), status.getCause());
        this.status = status;
    }

    /**
     * A failure for an entity, settings or secrets the sink cannot use; the core does not retry it.
     *
     * @param message what is wrong
     * @return the failure, INVALID_ARGUMENT
     */
    static SinkFailure invalid(String message) {
        return new SinkFailure(Status.INVALID_ARGUMENT.withDescription(message));
    }

    /**
     * Describes what a store, a client or a sink threw, for a status description.
     *
     * @param failure what was thrown
     * @return the name of its class without the package, followed by its message when it has one
     */
    static String describe(Throwable failure) {
        String name = failure.getClass().getSimpleName();
        return failure.getMessage() == null ? name : name + ": " + failure.getMessage();
    }

    /**
     * The status answered.
     *
     * @return the status
     */
    Status status() {
        return status;
    }
}
