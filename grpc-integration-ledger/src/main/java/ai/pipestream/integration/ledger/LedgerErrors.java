package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.EntityRevision;
import com.google.protobuf.Any;
import com.google.rpc.Code;
import com.google.rpc.ErrorInfo;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.StreamObserver;
import java.util.List;
import java.util.stream.Collectors;

/** Builds the gRPC failures the ledger answers with and ends calls with them. */
final class LedgerErrors {

    /** Domain of every {@code ErrorInfo} reason of the contract. */
    static final String DOMAIN = "integration.pipestream.ai";

    /** Reason of a current revision recorded with another fingerprint. */
    static final String REVISION_CONFLICT = "REVISION_CONFLICT";

    /** Reason of a derived revision offered for a live row that other entities are the sources of. */
    static final String LINEAGE_CONFLICT = "LINEAGE_CONFLICT";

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

    /**
     * A revision offered for a live row that is derived from other entities than the row is.
     *
     * @param assetId the row key
     * @param sources the source revisions the row is derived from; empty for a row that is not derived
     * @return FAILED_PRECONDITION with reason LINEAGE_CONFLICT
     */
    static StatusRuntimeException lineageConflict(String assetId, List<EntityRevision> sources) {
        String held = sources.stream().map(source -> AssetIds.of(source.getRef())).distinct()
                .collect(Collectors.joining(", "));
        ErrorInfo info = ErrorInfo.newBuilder()
                .setReason(LINEAGE_CONFLICT)
                .setDomain(DOMAIN)
                .putMetadata("asset_id", assetId)
                .putMetadata("derived_from", held)
                .build();
        return StatusProto.toStatusRuntimeException(com.google.rpc.Status.newBuilder()
                .setCode(Code.FAILED_PRECONDITION_VALUE)
                .setMessage(assetId + " is live and " + (held.isEmpty() ? "not derived"
                        : "derived from " + held) + "; another source cannot write it")
                .addDetails(Any.pack(info))
                .build());
    }
}
