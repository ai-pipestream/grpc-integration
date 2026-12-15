package ai.pipestream.server;

import com.google.protobuf.Any;
import com.google.rpc.ErrorInfo;
import io.grpc.Status;

import java.io.Serial;

/**
 * A write refused before or while it runs, with the status its response
 * carries. Reasons are those of the connector contract, in the domain
 * {@value #DOMAIN}.
 */
public final class WriteRefused extends RuntimeException {

    /** The {@code ErrorInfo} domain of the connector contract. */
    public static final String DOMAIN = "integration.pipestream.ai";
    /** Reason of a write whose dependency failed. */
    public static final String WRITE_DEPENDENCY_FAILED = "WRITE_DEPENDENCY_FAILED";

    @Serial
    private static final long serialVersionUID = 1L;

    private final transient com.google.rpc.Status status;

    /**
     * Creates the refusal.
     *
     * @param code the gRPC code
     * @param reason the {@code ErrorInfo} reason; empty for none
     * @param message the description
     */
    public WriteRefused(Status.Code code, String reason, String message) {
        super(message);
        this.status = status(code, reason, message);
    }

    /**
     * The status of the write's response.
     *
     * @return the status
     */
    public com.google.rpc.Status status() {
        return status;
    }

    /**
     * A status with one of the contract's reasons.
     *
     * @param code the gRPC code
     * @param reason the {@code ErrorInfo} reason; empty for none
     * @param message the description
     * @return the status
     */
    public static com.google.rpc.Status status(Status.Code code, String reason, String message) {
        com.google.rpc.Status.Builder status = com.google.rpc.Status.newBuilder()
                .setCode(code.value())
                .setMessage(message);
        if (!reason.isEmpty()) {
            status.addDetails(Any.pack(ErrorInfo.newBuilder().setReason(reason).setDomain(DOMAIN).build()));
        }
        return status.build();
    }
}
