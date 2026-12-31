package ai.pipestream.integration.entity;

import com.google.protobuf.Any;
import com.google.rpc.ErrorInfo;
import io.grpc.Status;
import io.grpc.Status.Code;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.StreamObserver;
import java.util.Map;

/** Builds the gRPC failures {@code EntityService} answers with and ends calls with them. */
final class EntityErrors {

    /** Domain of every {@code ErrorInfo} reason of the contract. */
    static final String DOMAIN = "integration.pipestream.ai";
    /** A PRE hook refused the action. */
    static final String HOOK_VETOED = "HOOK_VETOED";
    /** A PRE hook whose failure policy is FAIL_ACTION failed or timed out. */
    static final String HOOK_FAILED = "HOOK_FAILED";
    /** A watch of a run from a frame its log no longer holds. */
    static final String RUN_LOG_PRUNED = "RUN_LOG_PRUNED";
    /** A hook called an action back on the core. */
    static final String HOOK_REENTRANT = "HOOK_REENTRANT";

    private EntityErrors() {
    }

    /**
     * A request that breaks a rule of the contract.
     *
     * @param message what is wrong
     * @return INVALID_ARGUMENT
     */
    static StatusRuntimeException invalid(String message) {
        return Status.INVALID_ARGUMENT.withDescription(message).asRuntimeException();
    }

    /**
     * Something the request names that the core does not hold.
     *
     * @param what the kind of thing and its id
     * @return NOT_FOUND
     */
    static StatusRuntimeException notFound(String what) {
        return Status.NOT_FOUND.withDescription(what + " not found").asRuntimeException();
    }

    /**
     * A run, or a pass of a watch run, that the run store does not hold.
     *
     * @param runId the id the request names
     * @return NOT_FOUND
     */
    static StatusRuntimeException noRun(String runId) {
        return Status.NOT_FOUND.withDescription("run " + runId
                + " not found: it never was, or it is older than runs are kept").asRuntimeException();
    }

    /**
     * A failure with a reason of the contract's table.
     *
     * @param code the status code
     * @param reason the reason
     * @param message what happened
     * @param metadata the reason's metadata
     * @return the status with an {@code ErrorInfo} detail
     */
    static StatusRuntimeException reasoned(Code code, String reason, String message, Map<String, String> metadata) {
        return StatusProto.toStatusRuntimeException(com.google.rpc.Status.newBuilder()
                .setCode(code.value())
                .setMessage(message)
                .addDetails(Any.pack(ErrorInfo.newBuilder().setReason(reason).setDomain(DOMAIN)
                        .putAllMetadata(metadata).build()))
                .build());
    }

    /**
     * Ends a call with the failure a handler threw.
     *
     * @param observer the call
     * @param failure a status the core or a connector answered with, or anything else as INTERNAL
     */
    static void fail(StreamObserver<?> observer, Throwable failure) {
        if (failure instanceof StatusRuntimeException status) {
            observer.onError(status);
            return;
        }
        observer.onError(Status.INTERNAL.withDescription(String.valueOf(failure.getMessage()))
                .withCause(failure).asRuntimeException());
    }
}
