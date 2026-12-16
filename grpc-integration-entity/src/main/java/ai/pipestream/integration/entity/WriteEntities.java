package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.WriteEntityRequest;
import ai.pipestream.integration.v1.WriteEntityResponse;
import ai.pipestream.integration.v1.WriteHeader;
import ai.pipestream.integration.v1.WriteOperation;
import ai.pipestream.integration.v1.WriteReceipt;
import ai.pipestream.integration.v1.WriteRequest;
import ai.pipestream.integration.v1.WriteResponse;
import com.google.protobuf.Any;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.StreamObserver;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/**
 * Runs {@code WriteEntity}: checks the patch against the kind, runs the PRE
 * hooks on WRITE, sends one write without content on the connector's
 * {@code Write} stream and stores the receipt on the ledger row.
 */
final class WriteEntities {

    /** Reason of a kind or connection that cannot take the write. */
    static final String WRITE_UNSUPPORTED = "WRITE_UNSUPPORTED";
    /** Reason of a patch whose type the kind does not take. */
    static final String WRITE_INVALID_PATCH = "WRITE_INVALID_PATCH";

    private final Connectors connectors;
    private final PreHooks hooks;
    private final EntityRecorder recorder;
    private final LedgerServiceGrpc.LedgerServiceBlockingStub ledger;

    /**
     * Creates the runner.
     *
     * @param connectors resolves the saved connections
     * @param hooks runs the PRE hooks
     * @param recorder stores the receipts
     * @param ledger reads the recorded revision
     */
    WriteEntities(Connectors connectors, PreHooks hooks, EntityRecorder recorder,
            LedgerServiceGrpc.LedgerServiceBlockingStub ledger) {
        this.connectors = connectors;
        this.hooks = hooks;
        this.recorder = recorder;
        this.ledger = ledger;
    }

    /**
     * Runs one write.
     *
     * @param request the write
     * @return the receipt and the hook outcomes
     */
    WriteEntityResponse write(WriteEntityRequest request) {
        if (!request.hasRef()) {
            throw EntityErrors.invalid("ref is required");
        }
        EntityRef ref = request.getRef();
        Connectors.Resolved connection = connectors.saved(ref.getConnectionId());
        EntityGrpcService.sameConnection(ref, connection, "ref");
        WriteOperation operation = request.getOperation() == WriteOperation.WRITE_OPERATION_UNSPECIFIED
                ? WriteOperation.WRITE_OPERATION_UPDATE : request.getOperation();
        checkPatch(connection, kind(connection, ref), operation, request);
        String expected = expected(request, operation);
        WriteEntityResponse.Builder response = WriteEntityResponse.newBuilder();
        hooks.run(new PreHooks.Call(Action.ACTION_WRITE, connection.connectorId(), ref.getConnectionId(),
                Set.of(ref.getKind()), "", request), response::addHooks);
        String runId = "write-" + UUID.randomUUID();
        WriteHeader.Builder header = WriteHeader.newBuilder().setWriteId("1").setConnection(connection.context())
                .setOperation(operation).setExpectedRevisionId(expected)
                .setIdempotencyKey(request.getIdempotencyKey().isEmpty()
                        ? UUID.randomUUID().toString() : request.getIdempotencyKey())
                .setDryRun(request.getDryRun()).setRunId(runId).setDeleteMode(request.getDeleteMode())
                .addAllFitPolicies(request.getFitPoliciesList());
        if (operation == WriteOperation.WRITE_OPERATION_CREATE) {
            header.setParent(ref);
        } else {
            header.setTarget(ref);
        }
        if (request.hasPatch()) {
            header.setPatch(request.getPatch());
        }
        WriteReceipt receipt = send(connection, header.build());
        if (!request.getDryRun()) {
            recorder.receipt(new EntityRecorder.Source(connection.registration(), ref.getConnectionId(), runId,
                    Any.getDefaultInstance()), receipt);
        }
        return response.setReceipt(receipt).build();
    }

    private static EntityKind kind(Connectors.Resolved connection, EntityRef ref) {
        return connection.registration().getConnector().getKindsList().stream()
                .filter(declared -> declared.getKind().equals(ref.getKind())).findFirst()
                .orElseThrow(() -> EntityErrors.notFound("kind " + ref.getKind() + " of connector "
                        + connection.connectorId()));
    }

    /** Refuses a write the kind cannot take, or a patch of another type than the kind takes. */
    private static void checkPatch(Connectors.Resolved connection, EntityKind kind, WriteOperation operation,
            WriteEntityRequest request) {
        String sent = Fingerprints.typeName(request.getPatch().getTypeUrl());
        switch (operation) {
            case WRITE_OPERATION_UPDATE -> {
                String type = kind.getCapabilities().getWriteType();
                if (type.isEmpty()) {
                    throw unsupported("kind " + kind.getKind() + " is read-only");
                }
                if (!request.hasPatch() || !sent.equals(type)) {
                    throw invalidPatch("an update of kind " + kind.getKind() + " takes a " + type + " patch");
                }
            }
            case WRITE_OPERATION_CREATE -> {
                boolean creatable = connection.registration().getConnector().getKindsList().stream()
                        .anyMatch(created -> !created.getCapabilities().getCreateType().isEmpty()
                                && created.getCapabilities().getCreateType().equals(sent)
                                && created.getParentKindsList().contains(kind.getKind()));
                if (!request.hasPatch() || !creatable) {
                    throw invalidPatch("no kind of connector " + connection.connectorId() + " is created under "
                            + kind.getKind() + " from a " + (sent.isEmpty() ? "missing" : sent) + " patch");
                }
            }
            case WRITE_OPERATION_DELETE -> {
                if (!kind.getCapabilities().getSupportsDelete()) {
                    throw unsupported("kind " + kind.getKind() + " cannot be deleted");
                }
                if (request.hasPatch()) {
                    throw invalidPatch("a delete takes no patch");
                }
            }
            default -> throw EntityErrors.invalid("unknown operation " + operation);
        }
    }

    /** The expected revision: the caller's, the ledger's when asked for, or none. */
    private String expected(WriteEntityRequest request, WriteOperation operation) {
        if (!request.getExpectRecordedRevision()) {
            return request.getExpectedRevisionId();
        }
        if (!request.getExpectedRevisionId().isEmpty() || operation == WriteOperation.WRITE_OPERATION_CREATE) {
            throw EntityErrors.invalid("expect_recorded_revision goes with neither expected_revision_id nor CREATE");
        }
        Asset row = ledger.getAsset(GetAssetRequest.newBuilder().setRef(request.getRef()).build()).getAsset();
        if (row.getRevisionId().isEmpty()) {
            throw Status.FAILED_PRECONDITION.withDescription("the ledger holds no revision of " + row.getAssetId())
                    .asRuntimeException();
        }
        return row.getRevisionId();
    }

    /** Sends one write on the connector's Write stream and waits for its receipt. */
    private static WriteReceipt send(Connectors.Resolved connection, WriteHeader header) {
        CompletableFuture<WriteResponse> answer = new CompletableFuture<>();
        StreamObserver<WriteRequest> writes = ConnectorServiceGrpc.newStub(connection.channel())
                .write(new StreamObserver<>() {
                    @Override
                    public void onNext(WriteResponse response) {
                        if (response.getOutcomeCase() == WriteResponse.OutcomeCase.ACK
                                || response.getOutcomeCase() == WriteResponse.OutcomeCase.ERROR) {
                            answer.complete(response);
                        }
                    }

                    @Override
                    public void onError(Throwable failure) {
                        answer.completeExceptionally(failure);
                    }

                    @Override
                    public void onCompleted() {
                        answer.completeExceptionally(Status.INTERNAL.withDescription("connector "
                                + connection.connectorId() + " ended the Write stream with no answer")
                                .asRuntimeException());
                    }
                });
        writes.onNext(WriteRequest.newBuilder().setHeader(header).build());
        writes.onCompleted();
        WriteResponse response = await(answer);
        if (response.getOutcomeCase() == WriteResponse.OutcomeCase.ERROR) {
            throw StatusProto.toStatusRuntimeException(response.getError());
        }
        return response.getAck();
    }

    private static WriteResponse await(CompletableFuture<WriteResponse> answer) {
        try {
            return answer.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw Status.CANCELLED.withDescription("interrupted while waiting for the write").withCause(e)
                    .asRuntimeException();
        } catch (ExecutionException e) {
            if (e.getCause() instanceof StatusRuntimeException status) {
                throw status;
            }
            throw Status.fromThrowable(e.getCause()).asRuntimeException();
        }
    }

    private static StatusRuntimeException unsupported(String message) {
        return EntityErrors.reasoned(Status.Code.FAILED_PRECONDITION, WRITE_UNSUPPORTED, message, Map.of());
    }

    private static StatusRuntimeException invalidPatch(String message) {
        return EntityErrors.reasoned(Status.Code.INVALID_ARGUMENT, WRITE_INVALID_PATCH, message, Map.of());
    }
}
