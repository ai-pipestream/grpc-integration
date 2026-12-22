package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.FetchFrame;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.FetchResponse;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.SourceGuard;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.Iterator;
import java.util.Map;
import java.util.Optional;

/**
 * Reads the envelope of a recorded revision for Map and Project. The row's
 * current revision comes from the payload store. A revision the store does
 * not hold, or holds as a partial envelope, is fetched through the connector
 * and used only when the connector answers that revision: the current one
 * always, a past one for a kind with supports_revision_fetch. A derived
 * entity is read from the store alone. Nothing that is fetched is recorded.
 */
final class TransformInputs {

    /**
     * A recorded revision found on the ledger.
     *
     * @param revision the revision asked for
     * @param row the entity's row as it is now
     * @param current true when the row is live at that revision
     * @param connection the saved connection the entity was read through
     */
    record Found(EntityRevision revision, Asset row, boolean current, Connectors.Resolved connection) {

        /**
         * The row's state a derived row of this revision is recorded under.
         *
         * @return a guard that holds only while the row is live at the revision
         */
        SourceGuard guard() {
            return SourceGuard.newBuilder().setSource(row.getRef()).setRevisionId(revision.getRevisionId())
                    .setDeletedPosition(row.getDeletedPosition()).build();
        }
    }

    private final Connectors connectors;
    private final EntityRecorder recorder;
    private final PayloadStore payloads;
    private final LedgerServiceGrpc.LedgerServiceBlockingStub ledger;
    private final LineageWalk history;

    /**
     * Creates the reader.
     *
     * @param connectors resolves the saved connections
     * @param recorder computes the revision of a fetched envelope and settles the payload store
     * @param payloads holds the recorded envelopes
     * @param ledger reads the rows
     * @param history finds a revision that is no longer the row's current one
     */
    TransformInputs(Connectors connectors, EntityRecorder recorder, PayloadStore payloads,
            LedgerServiceGrpc.LedgerServiceBlockingStub ledger, LineageWalk history) {
        this.connectors = connectors;
        this.recorder = recorder;
        this.payloads = payloads;
        this.ledger = ledger;
        this.history = history;
    }

    /**
     * Finds a recorded revision on the ledger.
     *
     * @param revision the entity and its revision
     * @return the revision, its row and its connection
     * @throws StatusRuntimeException INVALID_ARGUMENT when the ref or the revision is missing or the
     *     ref names another connector than the connection's; NOT_FOUND for an unknown connection,
     *     an unrecorded entity or a revision the ledger never recorded
     */
    Found find(EntityRevision revision) {
        EntityRef ref = revision.getRef();
        if (!revision.hasRef() || ref.getNativeId().isEmpty()) {
            throw EntityErrors.invalid("input.revision.ref with a native_id is required");
        }
        if (revision.getRevisionId().isEmpty()) {
            throw EntityErrors.invalid("input.revision.revision_id is required");
        }
        Connectors.Resolved connection = connectors.saved(ref.getConnectionId());
        Asset row = ledger.getAsset(GetAssetRequest.newBuilder().setRef(ref).build()).getAsset();
        if (!row.hasLineage()) {
            EntityGrpcService.sameConnection(ref, connection, "input.revision.ref");
        }
        boolean current = !row.hasDeletedAt() && row.getRevisionId().equals(revision.getRevisionId());
        if (!current && history.recorded(revision).isEmpty()) {
            throw EntityErrors.notFound("revision " + revision.getRevisionId() + " of " + row.getAssetId());
        }
        return new Found(revision, row, current, connection);
    }

    /**
     * Reads the envelope of a revision.
     *
     * @param found the revision as found on the ledger
     * @return the envelope, with the row's ref and access
     * @throws StatusRuntimeException FAILED_PRECONDITION / CONTENT_UNAVAILABLE when the payload store
     *     does not hold the full envelope of the revision and the connector cannot or does not answer
     *     it; the connector's status when its Fetch fails
     */
    Entity envelope(Found found) {
        Asset row = found.row();
        String revisionId = found.revision().getRevisionId();
        if (found.current()) {
            Optional<Entity> held = recorder.settled(row.getRef(), () -> payloads.get(row.getAssetId()))
                    .filter(envelope -> envelope.getRevisionId().equals(revisionId) && !envelope.getPartial());
            if (held.isPresent()) {
                return held.get();
            }
        }
        if (row.hasLineage()) {
            throw unavailable("the payload store holds no envelope of revision " + revisionId
                    + " of derived entity " + row.getAssetId(), row);
        }
        Connectors.Resolved connection = found.connection();
        EntityKind kind = connection.registration().getConnector().getKindsList().stream()
                .filter(declared -> declared.getKind().equals(row.getRef().getKind())).findFirst()
                .orElseThrow(() -> EntityErrors.notFound("kind " + row.getRef().getKind() + " of connector "
                        + connection.connectorId()));
        boolean exact = kind.getCapabilities().getSupportsRevisionFetch();
        if (!found.current() && !exact) {
            throw unavailable("revision " + revisionId + " of " + row.getAssetId() + " is not the current one,"
                    + " its envelope is not stored, and kind " + kind.getKind() + " cannot fetch a past revision",
                    row);
        }
        Entity fetched = fetch(connection, row.getRef(), exact ? revisionId : "");
        String fetchedRevision;
        try {
            fetchedRevision = recorder.revision(connection.registration(), fetched);
        } catch (IllegalArgumentException e) {
            throw Status.INTERNAL.withDescription("connector " + connection.connectorId()
                    + " answered Fetch with an envelope the core cannot fingerprint: " + e.getMessage())
                    .withCause(e).asRuntimeException();
        }
        if (!fetchedRevision.equals(revisionId)) {
            throw EntityErrors.reasoned(Status.Code.FAILED_PRECONDITION, ContentReads.CONTENT_UNAVAILABLE,
                    "the envelope of revision " + revisionId + " of " + row.getAssetId() + " is not stored,"
                            + " and the source now holds revision " + fetchedRevision,
                    Map.of("current_revision_id", fetchedRevision));
        }
        Entity.Builder envelope = fetched.toBuilder().setRef(row.getRef()).setRevisionId(revisionId).clearAccess();
        if (row.hasAccess()) {
            envelope.setAccess(row.getAccess());
        }
        return envelope.build();
    }

    /** Reads an entity through the connector's Fetch, without its content. */
    private static Entity fetch(Connectors.Resolved connection, EntityRef ref, String revisionId) {
        Iterator<FetchResponse> frames = connection.connector().fetch(FetchRequest.newBuilder()
                .setConnection(connection.context()).setRef(ref).setRevisionId(revisionId).build());
        Entity entity = null;
        while (frames.hasNext()) {
            FetchFrame frame = frames.next().getFrame();
            if (frame.hasEntity()) {
                entity = frame.getEntity();
            }
        }
        if (entity == null) {
            throw Status.INTERNAL.withDescription("connector " + connection.connectorId()
                    + " answered Fetch with no entity").asRuntimeException();
        }
        return entity;
    }

    private static StatusRuntimeException unavailable(String message, Asset row) {
        return EntityErrors.reasoned(Status.Code.FAILED_PRECONDITION, ContentReads.CONTENT_UNAVAILABLE, message,
                row.hasDeletedAt() || row.getRevisionId().isEmpty() ? Map.of()
                        : Map.of("current_revision_id", row.getRevisionId()));
    }
}
