package ai.pipestream.integration.catalog;

import com.google.protobuf.Any;
import com.google.rpc.Code;
import com.google.rpc.ErrorInfo;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.StreamObserver;

/** Builds the gRPC failures the catalog answers with and ends calls with them. */
final class CatalogErrors {

    /** Domain of every {@code ErrorInfo} reason of the contract. */
    static final String DOMAIN = "integration.pipestream.ai";

    /** Reason of a connector id that is registered to another endpoint. */
    static final String CONNECTOR_EXISTS = "CONNECTOR_EXISTS";

    /** Reason of a descriptor refresh that breaks the stored one. */
    static final String SCHEMA_INCOMPATIBLE = "SCHEMA_INCOMPATIBLE";

    private CatalogErrors() {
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
     * Something the request names that the catalog does not hold.
     *
     * @param what the kind of thing and its id
     * @return NOT_FOUND
     */
    static StatusRuntimeException notFound(String what) {
        return Status.NOT_FOUND.withDescription(what + " not found").asRuntimeException();
    }

    /**
     * An id that is taken.
     *
     * @param message what holds it
     * @return ALREADY_EXISTS
     */
    static StatusRuntimeException exists(String message) {
        return Status.ALREADY_EXISTS.withDescription(message).asRuntimeException();
    }

    /**
     * A request the catalog's state does not allow.
     *
     * @param message what stands in the way
     * @return FAILED_PRECONDITION
     */
    static StatusRuntimeException precondition(String message) {
        return Status.FAILED_PRECONDITION.withDescription(message).asRuntimeException();
    }

    /**
     * A failure with a reason of the contract's table.
     *
     * @param code the status code
     * @param reason the reason
     * @param message what happened
     * @return the status with an {@code ErrorInfo} detail
     */
    static StatusRuntimeException reasoned(Code code, String reason, String message) {
        return StatusProto.toStatusRuntimeException(com.google.rpc.Status.newBuilder()
                .setCode(code.getNumber())
                .setMessage(message)
                .addDetails(Any.pack(ErrorInfo.newBuilder().setReason(reason).setDomain(DOMAIN).build()))
                .build());
    }

    /**
     * Ends a call with the failure a handler threw.
     *
     * @param observer the call
     * @param failure a status the catalog built, or anything else as INTERNAL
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
