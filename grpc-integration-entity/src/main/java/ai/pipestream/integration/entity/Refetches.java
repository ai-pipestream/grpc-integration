package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.FetchFrame;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.FetchResponse;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.server.GrpcTransport;
import com.google.protobuf.Any;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.Iterator;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Fetches an entity again through its connector when the payload store
 * holds no envelope of its row's revision, and records what was read under
 * a run id of its own; a NOT_FOUND is recorded as a delete.
 */
final class Refetches {

    /** An entity that cannot be had again: what wanted it fails on the row for good. */
    static final class Unreadable extends RuntimeException {

        private static final long serialVersionUID = 1L;

        Unreadable(String message) {
            super(message);
        }
    }

    private final Connectors connectors;
    private final EntityRecorder recorder;
    private final LedgerServiceGrpc.LedgerServiceBlockingStub ledger;

    /**
     * Creates the reader.
     *
     * @param connectors reaches the connectors
     * @param recorder records what was fetched
     * @param ledger reads the row after recording
     */
    Refetches(Connectors connectors, EntityRecorder recorder, LedgerServiceGrpc.LedgerServiceBlockingStub ledger) {
        this.connectors = connectors;
        this.recorder = recorder;
        this.ledger = ledger;
    }

    /**
     * Fetches the entity of a row and records it.
     *
     * @param row the row, which derives from nothing
     * @param timeout the longest the Fetch may take
     * @param purpose what the entity is fetched for, as an error names it
     * @return the row after recording
     * @throws Unreadable when the entity cannot be fetched or recorded
     * @throws LedgerWorkers.Overdue when the Fetch does not end within the timeout
     * @throws StatusRuntimeException when the failure says nothing about the row
     */
    Asset refetch(Asset row, Duration timeout, String purpose) {
        Connectors.Resolved connection = connectors.saved(row.getRef().getConnectionId());
        EntityRecorder.Source source = new EntityRecorder.Source(connection.registration(),
                row.getRef().getConnectionId(), "refetch-" + UUID.randomUUID(), Any.getDefaultInstance());
        Change.Builder change = Change.newBuilder().setChangeId(source.runId())
                .setOccurredAt(LedgerWorkers.timestamp(Instant.now()));
        try {
            Entity entity = fetched(connection, row, timeout, purpose);
            recorder.record(source, change.setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT).setEntity(entity)
                    .build());
        } catch (EntityRecorder.RefusedEntity e) {
            throw new Unreadable("the entity fetched again was refused: " + e.getMessage());
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                if (LedgerWorkers.waits(e)) {
                    throw e;
                }
                throw new Unreadable((GrpcTransport.messageTooLarge(e.getStatus())
                        ? "the entity fetched again is larger than the core accepts: "
                        : "fetching the entity again failed: ") + e.getStatus().getCode() + ": "
                        + e.getStatus().getDescription());
            }
            recorder.record(source, change.setOperation(ChangeOperation.CHANGE_OPERATION_DELETE)
                    .setEntity(Entity.newBuilder().setRef(row.getRef())).build());
        }
        return ledger.getAsset(GetAssetRequest.newBuilder().setRef(row.getRef()).build()).getAsset();
    }

    /** Reads the entity through the connector's Fetch, with security when the row holds it. */
    private static Entity fetched(Connectors.Resolved connection, Asset row, Duration timeout, String purpose) {
        Entity entity = null;
        try {
            Iterator<FetchResponse> frames = connection.connector()
                    .withDeadlineAfter(timeout.toNanos(), TimeUnit.NANOSECONDS)
                    .fetch(FetchRequest.newBuilder().setConnection(connection.context()).setRef(row.getRef())
                            .setIncludeSecurity(row.hasAccess()).build());
            while (frames.hasNext()) {
                FetchFrame frame = frames.next().getFrame();
                if (frame.hasEntity()) {
                    entity = frame.getEntity();
                }
            }
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED) {
                throw new LedgerWorkers.Overdue("connector " + connection.connectorId()
                        + " did not answer the Fetch of " + row.getAssetId() + " for " + purpose + " within "
                        + timeout, e);
            }
            throw e;
        }
        if (entity == null) {
            throw Status.INTERNAL.withDescription("connector " + connection.connectorId()
                    + " answered Fetch with no entity").asRuntimeException();
        }
        return entity;
    }
}
