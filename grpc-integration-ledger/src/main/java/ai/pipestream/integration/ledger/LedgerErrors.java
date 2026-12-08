package ai.pipestream.integration.ledger;

import com.google.protobuf.Any;
import com.google.rpc.Code;
import com.google.rpc.ErrorInfo;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.StreamObserver;

/** Builds the gRPC failures the ledger answers with and ends calls with them. */
final class LedgerErrors {

    /** Domain of every {@code ErrorInfo} reason of the contract. */
    static final String DOMAIN = "integration.pipestream.ai";

    /** Reason of a current revision recorded with another fingerprint. */
    static final String REVISION_CONFLICT = "REVISION_CONFLICT";

    private LedgerErrors() {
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
     * A row the request names that the ledger does not hold.
     *
     * @param assetId the row key
     * @return NOT_FOUND
     */
    static StatusRuntimeException notFound(String assetId) {
        return Status.NOT_FOUND.withDescription("asset not found: " + assetId).asRuntimeException();
    }

    /**
     * Ends a call with the failure a handler threw.
     *
     * @param observer the call
     * @param failure a status the ledger built, or anything else as INTERNAL
     */
    static void fail(StreamObserver<?> observer, Throwable failure) {
        if (failure instanceof StatusRuntimeException status) {
            observer.onError(status);
            return;
        }
        observer.onError(Status.INTERNAL.withDescription(String.valueOf(failure.getMessage()))
                .withCause(failure).asRuntimeException());
    }

    /**
     * The current revision recorded again with a different fingerprint.
     *
     * @param assetId the row key
     * @param revisionId the revision both envelopes carry
     * @return FAILED_PRECONDITION with reason REVISION_CONFLICT
     */
    static StatusRuntimeException revisionConflict(String assetId, String revisionId) {
        ErrorInfo info = ErrorInfo.newBuilder()
                .setReason(REVISION_CONFLICT)
                .setDomain(DOMAIN)
                .putMetadata("asset_id", assetId)
                .putMetadata("revision_id", revisionId)
                .build();
        return StatusProto.toStatusRuntimeException(com.google.rpc.Status.newBuilder()
                .setCode(Code.FAILED_PRECONDITION_VALUE)
                .setMessage("revision " + revisionId + " of " + assetId
                        + " was recorded with another fingerprint")
                .addDetails(Any.pack(info))
                .build());
    }
}
