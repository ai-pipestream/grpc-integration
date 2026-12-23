package ai.pipestream.integration.entity;

import ai.pipestream.integration.catalog.Catalog;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ConnectorRegistration;
import ai.pipestream.integration.v1.DeleteAssetRequest;
import ai.pipestream.integration.v1.DeleteAssetResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityError;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.KindRole;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.RecordAssetRequest;
import ai.pipestream.integration.v1.RecordAssetResponse;
import ai.pipestream.integration.v1.RecordWriteReceiptRequest;
import ai.pipestream.integration.v1.RefreshAccessRequest;
import ai.pipestream.integration.v1.SourceGuard;
import ai.pipestream.integration.v1.WriteReceipt;
import com.google.protobuf.Any;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.rpc.Code;
import com.google.rpc.ErrorInfo;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Records on the ledger the changes a connector emits: it checks each entity
 * against the connector's kinds, sets the fields the core owns (fingerprint,
 * revision_id when the source has none, schema_fingerprint,
 * options_fingerprint, and the claim check in place of the connector's
 * Content.reference), writes or deletes the row, and answers each change as
 * recorded, with self_write, access_only and row_version set. The envelope
 * of every row written is kept in the payload store, and a write or delete
 * of an access control refreshes the access of the rows it guards. Inline
 * content bytes are kept in the payload store alone: the row and the change
 * answered carry the claim check of the entity's revision in their place.
 */
final class EntityRecorder {

    /**
     * The reasons the ledger refuses one entity with: a revision recorded
     * with another fingerprint, and a derived entity whose row is live and
     * derived from another source.
     */
    private static final Set<String> REFUSALS = Set.of("REVISION_CONFLICT", "LINEAGE_CONFLICT");

    /**
     * What changes are recorded under.
     *
     * @param registration the connector that emitted them
     * @param connectionId the saved connection they were read through
     * @param runId the run recorded on the rows
     * @param options the request options they were produced under; the
     *     default instance when the request carried none
     */
    record Source(ConnectorRegistration registration, String connectionId, String runId, Any options) {
    }

    /**
     * One change as recorded.
     *
     * @param change the change with the core-set fields filled
     * @param row the ledger row after the call
     * @param late true when the observation was older than the row and went to the history only
     * @param staleSource true when a derived row's source moved on and the row went to the history only
     */
    record Recorded(Change change, Asset row, boolean late, boolean staleSource) {
    }

    /** An entity the core refuses to record, with the error to report for it. */
    static final class RefusedEntity extends RuntimeException {

        private static final long serialVersionUID = 1L;

        /** The error to report. */
        private final transient EntityError error;

        RefusedEntity(EntityError error) {
            super(error.getStatus().getMessage());
            this.error = error;
        }

        /**
         * The error to report for the entity.
         *
         * @return the ref and the status
         */
        EntityError error() {
            return error;
        }
    }

    /** How many locks the entities are spread over. */
    private static final int STRIPES = 64;

    /**
     * Held from the ledger write of a row until its envelope is kept, so a
     * reader of the payload store never sees a row the ledger answers with
     * the envelope of its revision still to come. Shared by every recorder
     * of the process, as recorders of one ledger share its payload store.
     */
    private static final ReentrantLock[] STRIPE_LOCKS = new ReentrantLock[STRIPES];

    static {
        for (int i = 0; i < STRIPES; i++) {
            STRIPE_LOCKS[i] = new ReentrantLock();
        }
    }

    private final Catalog catalog;
    private final LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledger;
    private final LedgerServiceGrpc.LedgerServiceBlockingStub rows;
    private final PayloadStore payloads;

    /**
     * Creates a recorder.
     *
     * @param catalog the catalog the connectors' descriptor sets come from
     * @param ledger the ledger the rows are written to, on a channel that serves LedgerService too
     * @param payloads keeps the current envelope of every row written
     */
    EntityRecorder(Catalog catalog, LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledger,
            PayloadStore payloads) {
        this.catalog = catalog;
        this.ledger = ledger;
        this.rows = LedgerServiceGrpc.newBlockingStub(ledger.getChannel());
        this.payloads = payloads;
    }

    /**
     * Reads what depends on an entity's envelope once no write of its row is
     * half done: a write in progress is waited for, and none starts until the
     * read returns.
     *
     * @param ref the entity
     * @param read reads the payload store, and what goes with it
     * @param <T> what the read returns
     * @return what the read returned
     */
    <T> T settled(EntityRef ref, Supplier<T> read) {
        ReentrantLock lock = stripe(ref);
        lock.lock();
        try {
            return read.get();
        } finally {
            lock.unlock();
        }
    }

    private static ReentrantLock stripe(EntityRef ref) {
        return STRIPE_LOCKS[Math.floorMod(ref.hashCode(), STRIPES)];
    }

    /**
     * The revision an emitted envelope is recorded under: the source's own,
     * or the envelope's fingerprint when the source has none.
     *
     * @param registration the connector that emitted it
     * @param emitted the envelope as the connector sent it
     * @return the revision
     * @throws IllegalArgumentException when the payload does not parse under its descriptor
     */
    String revision(ConnectorRegistration registration, Entity emitted) {
        if (!emitted.getRevisionId().isEmpty()) {
            return emitted.getRevisionId();
        }
        if (!emitted.getFingerprint().isEmpty()) {
            return emitted.getFingerprint();
        }
        return Fingerprints.entity(emitted,
                name -> catalog.messageType(registration.getSchemaFingerprint(), name).orElse(null));
    }

    /**
     * Records one change.
     *
     * @param source what it is recorded under
     * @param change the change as the connector emitted it
     * @return the change as recorded, with its row; for a delete, also one
     *     change per row the delete cascaded to
     * @throws RefusedEntity when the entity breaks a rule of its kind, or
     *     its revision was recorded with another fingerprint
     * @throws StatusRuntimeException when the ledger fails
     */
    List<Recorded> record(Source source, Change change) {
        EntityKind kind = checked(source, change);
        if (change.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE) {
            return deleting(source.registration(), deleted -> delete(source.runId(), change, deleted));
        }
        Recorded recorded = upsert(source, kind, change);
        if (kind.getRole() == KindRole.KIND_ROLE_ACCESS_CONTROL && recorded.change().getRowVersion() > 0
                && !recorded.change().getAccessOnly()) {
            refreshAccess(recorded.change().getEntity().getRef());
        }
        return List.of(recorded);
    }

    /** Gives the rows a written or deleted access control guards a new row_version, a page at a time. */
    private void refreshAccess(EntityRef control) {
        String token = "";
        do {
            token = ledger.refreshAccess(RefreshAccessRequest.newBuilder().setControl(control)
                    .setPageToken(token).build()).getNextPageToken();
        } while (!token.isEmpty());
    }

    /**
     * Runs a ledger call that marks rows deleted, then refreshes the access of
     * the rows guarded by the access controls among them. When the call fails
     * part-way, the rows it had marked by then count.
     *
     * @param registration the connector of the rows
     * @param call makes the call and adds the entity of each row it answers to the list it is given
     * @param <T> what the call returns
     * @return what the call returned
     * @throws StatusRuntimeException when the ledger fails
     */
    <T> T deleting(ConnectorRegistration registration, Function<List<EntityRef>, T> call) {
        List<EntityRef> deleted = new ArrayList<>();
        T answer;
        try {
            answer = call.apply(deleted);
        } catch (RuntimeException e) {
            try {
                refreshAccess(registration, deleted);
            } catch (RuntimeException again) {
                e.addSuppressed(again);
            }
            throw e;
        }
        refreshAccess(registration, deleted);
        return answer;
    }

    private void refreshAccess(ConnectorRegistration registration, List<EntityRef> deleted) {
        for (EntityRef entity : deleted) {
            if (accessControl(registration, entity.getKind())) {
                refreshAccess(entity);
            }
        }
    }

    private static boolean accessControl(ConnectorRegistration registration, String kind) {
        return registration.getConnector().getKindsList().stream().anyMatch(declared ->
                declared.getKind().equals(kind) && declared.getRole() == KindRole.KIND_ROLE_ACCESS_CONTROL);
    }

    /**
     * Stores the receipt of a write the connector accepted on the row of the
     * entity written, so the write's echo is recognised. A receipt with no
     * revision (a delete) has no echo and is not stored.
     *
     * @param source what the write ran under
     * @param receipt the connector's receipt
     * @throws StatusRuntimeException INTERNAL when the receipt names no
     *     entity of the connection; the ledger's status when it fails
     */
    void receipt(Source source, WriteReceipt receipt) {
        EntityRef entity = receipt.getEntity();
        if (!receipt.hasEntity() || entity.getNativeId().isEmpty()
                || !entity.getConnectorId().equals(source.registration().getConnector().getConnectorId())
                || !entity.getConnectionId().equals(source.connectionId())) {
            throw Status.INTERNAL.withDescription("connector " + source.registration().getConnector()
                    .getConnectorId() + " answered a receipt that names no entity of connection "
                    + source.connectionId() + ": " + entity).asRuntimeException();
        }
        if (!receipt.getRevisionId().isEmpty()) {
            ledger.recordWriteReceipt(RecordWriteReceiptRequest.newBuilder().setReceipt(receipt).build());
        }
    }

    /**
     * Records one derived entity a producer emitted, while its source is
     * still as the guard says.
     *
     * @param runId the run recorded on the row
     * @param change the producer's change, its entity completed (lineage,
     *     fingerprints, revision)
     * @param guard the source as it was when the producer started
     * @return the change as recorded
     * @throws RefusedEntity when the revision was recorded with another fingerprint, or the row is
     *     live and derived from another source
     * @throws StatusRuntimeException when the ledger fails
     */
    Recorded derived(String runId, Change change, SourceGuard guard) {
        return write(runId, change, change.getEntity(), guard);
    }

    private Recorded upsert(Source source, EntityKind kind, Change change) {
        return write(source.runId(), change, completed(source, kind, change.getEntity()), null);
    }

    /**
     * Writes the row of a completed envelope and keeps the envelope. The row
     * and the change answered carry content by claim check; inline content
     * bytes stay in the envelope kept.
     */
    private Recorded write(String runId, Change change, Entity entity, SourceGuard guard) {
        Entity byReference = ClaimChecks.byReference(entity);
        RecordAssetRequest.Builder request = RecordAssetRequest.newBuilder()
                .setAsset(asset(byReference, runId, change.getCursor()));
        if (guard != null) {
            request.setSourceGuard(guard);
        }
        RecordAssetResponse recorded;
        boolean accessOnly;
        ReentrantLock lock = stripe(entity.getRef());
        lock.lock();
        try {
            try {
                recorded = ledger.recordAsset(request.build());
            } catch (StatusRuntimeException e) {
                throw conflict(entity.getRef(), e).orElseThrow(() -> e);
            }
            accessOnly = recorded.getAccessWritten() && !recorded.getWritten();
            keep(entity, recorded, accessOnly);
        } finally {
            lock.unlock();
        }
        boolean written = recorded.getWritten();
        return new Recorded(change.toBuilder().setEntity(byReference)
                .setSelfWrite(written && recorded.getAsset().getSelfWrite())
                .setAccessOnly(accessOnly)
                .setRowVersion(written || accessOnly ? recorded.getAsset().getRowVersion() : 0)
                .build(), recorded.getAsset(), recorded.getLate(), recorded.getStaleSource());
    }

    /**
     * Keeps the envelope of a written row, with the access the row holds, in
     * the payload store; a full envelope of the row's current revision that
     * was not a write is kept when the store holds none of that revision.
     */
    private void keep(Entity observed, RecordAssetResponse recorded, boolean accessOnly) {
        Asset row = recorded.getAsset();
        Optional<Entity> current = payloads.get(row.getAssetId());
        Entity stored;
        if (recorded.getWritten()) {
            stored = observed;
        } else if (accessOnly) {
            stored = current.orElse(observed);
        } else if (!recorded.getLate() && !recorded.getStaleSource() && !observed.getPartial()
                && observed.getRevisionId().equals(row.getRevisionId()) && current
                        .filter(envelope -> envelope.getRevisionId().equals(row.getRevisionId())).isEmpty()) {
            stored = observed;
        } else {
            return;
        }
        Entity.Builder envelope = stored.toBuilder();
        if (row.hasAccess()) {
            envelope.setAccess(row.getAccess());
        }
        payloads.put(row.getAssetId(), envelope.build());
    }

    /**
     * Records a supersede tombstone: deletes a derived row its producer did
     * not emit again, and the rows derived from it.
     *
     * @param runId the run recorded on the rows
     * @param tombstone the DELETE change, its entity the row's ref and lineage
     * @return the tombstone as recorded, then one change per row the delete cascaded to
     * @throws StatusRuntimeException when the ledger fails
     */
    List<Recorded> supersede(String runId, Change tombstone) {
        List<Recorded> marked = delete(runId, tombstone, new ArrayList<>());
        Recorded named = marked.getFirst();
        marked.set(0, new Recorded(named.change().toBuilder().setEntity(tombstone.getEntity()).build(), named.row(),
                named.late(), named.staleSource()));
        return marked;
    }

    /**
     * Deletes the change's entity on the ledger and drops the envelopes of the rows marked.
     *
     * @param deleted takes the entity of each row marked, as the ledger answers it
     * @return the change as recorded, then one change per row a cascade marked
     */
    private List<Recorded> delete(String runId, Change change, List<EntityRef> deleted) {
        DeleteAssetRequest.Builder request = DeleteAssetRequest.newBuilder()
                .setRef(change.getEntity().getRef()).setRunId(runId).setCursor(change.getCursor())
                .setObservedAt(change.getOccurredAt());
        Change base = change.toBuilder().setEntity(Entity.newBuilder().setRef(change.getEntity().getRef()))
                .clearSelfWrite().clearAccessOnly().setRowVersion(0).build();
        List<Recorded> marked = new ArrayList<>();
        Iterator<DeleteAssetResponse> rows = ledger.deleteAsset(request.build());
        while (rows.hasNext()) {
            DeleteAssetResponse row = rows.next();
            Asset asset = row.getAsset();
            deleted.add(asset.getRef());
            drop(asset);
            if (marked.isEmpty() && row.getCascaded()) {
                marked.add(new Recorded(base, Asset.getDefaultInstance(), false, false));
            }
            marked.add(new Recorded(base.toBuilder()
                    .setChangeId(row.getCascaded() ? base.getChangeId() + "/" + asset.getAssetId()
                            : base.getChangeId())
                    .setEntity(Entity.newBuilder().setRef(asset.getRef()))
                    .setRowVersion(asset.getRowVersion())
                    .build(), asset, false, false));
        }
        if (marked.isEmpty()) {
            marked.add(new Recorded(base, Asset.getDefaultInstance(), false, false));
        }
        return marked;
    }

    /** Removes the envelope of a row that was marked deleted, unless the row lives again. */
    private void drop(Asset marked) {
        settled(marked.getRef(), () -> {
            Asset row = rows.getAsset(GetAssetRequest.newBuilder().setRef(marked.getRef()).build()).getAsset();
            if (row.hasDeletedAt()) {
                payloads.remove(row.getAssetId());
            }
            return row;
        });
    }

    /** Sets the fields the core owns on a checked envelope. */
    private Entity completed(Source source, EntityKind kind, Entity emitted) {
        ConnectorRegistration registration = source.registration();
        Function<String, Descriptor> types = name -> catalog
                .messageType(registration.getSchemaFingerprint(), name).orElse(null);
        Entity.Builder entity = emitted.toBuilder();
        if (entity.getSchemaFingerprint().isEmpty()) {
            entity.setSchemaFingerprint(registration.getSchemaFingerprint());
        }
        entity.clearOptionsFingerprint();
        try {
            if (entity.getPartial() && !source.options().equals(Any.getDefaultInstance())) {
                entity.setOptionsFingerprint(Fingerprints.options(source.options(), types));
            }
            if (entity.getFingerprint().isEmpty()) {
                entity.setFingerprint(Fingerprints.entity(emitted, types));
            }
        } catch (IllegalArgumentException e) {
            throw refused(emitted.getRef(), "kind " + kind.getKind() + ": " + e.getMessage());
        }
        if (entity.getRevisionId().isEmpty()) {
            entity.setRevisionId(entity.getFingerprint());
        }
        if (entity.getContent().hasReference()) {
            entity.setContent(entity.getContent().toBuilder()
                    .setReference(ClaimChecks.mint(entity.getRef(), entity.getRevisionId())));
        }
        return entity.build();
    }

    /** The ledger row of a completed envelope. */
    private static Asset asset(Entity entity, String runId, String cursor) {
        Asset.Builder asset = Asset.newBuilder()
                .setRef(entity.getRef())
                .setRevisionId(entity.getRevisionId())
                .setPreviousRevisionId(entity.getPreviousRevisionId())
                .setFingerprint(entity.getFingerprint())
                .setSchemaFingerprint(entity.getSchemaFingerprint())
                .addAllParents(entity.getParentsList())
                .setTitle(entity.getTitle())
                .setSourceUri(entity.getSourceUri())
                .setRunId(runId)
                .setCursor(cursor)
                .setPartial(entity.getPartial())
                .setOptionsFingerprint(entity.getOptionsFingerprint())
                .setContentRevisionId(entity.getContentRevisionId())
                .putAllAttributes(entity.getAttributesMap());
        if (entity.hasContent()) {
            asset.setContent(entity.getContent());
        }
        if (entity.hasModifiedAt()) {
            asset.setModifiedAt(entity.getModifiedAt());
        }
        if (entity.hasObservedAt()) {
            asset.setObservedAt(entity.getObservedAt());
        }
        if (entity.hasScope()) {
            asset.setScope(entity.getScope());
        }
        if (entity.hasAccess()) {
            asset.setAccess(entity.getAccess());
        }
        if (entity.hasSourceOfRecord()) {
            asset.setSourceOfRecord(entity.getSourceOfRecord());
        }
        if (entity.hasLineage()) {
            asset.setLineage(entity.getLineage());
        }
        return asset.build();
    }

    /**
     * Checks a connector's change against the rules of its kind.
     *
     * @return the kind of the entity
     */
    private static EntityKind checked(Source source, Change change) {
        EntityRef ref = change.getEntity().getRef();
        String connectorId = source.registration().getConnector().getConnectorId();
        if (!change.getEntity().hasRef() || ref.getNativeId().isEmpty()) {
            throw refused(ref, "the entity has no ref with a native_id");
        }
        if (!ref.getConnectorId().equals(connectorId) || !ref.getConnectionId().equals(source.connectionId())) {
            throw refused(ref, "the ref names connector " + ref.getConnectorId() + " and connection "
                    + ref.getConnectionId() + ", not " + connectorId + " and " + source.connectionId());
        }
        EntityKind kind = source.registration().getConnector().getKindsList().stream()
                .filter(declared -> declared.getKind().equals(ref.getKind())).findFirst()
                .orElseThrow(() -> refused(ref, "connector " + connectorId + " declares no kind " + ref.getKind()));
        if (change.getOperation() != ChangeOperation.CHANGE_OPERATION_UPSERT
                && change.getOperation() != ChangeOperation.CHANGE_OPERATION_DELETE) {
            throw refused(ref, "the change has no operation");
        }
        if (!change.hasOccurredAt()) {
            throw refused(ref, "the change has no occurred_at");
        }
        if (change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT) {
            checkEnvelope(source, kind, change.getEntity());
        }
        return kind;
    }

    private static void checkEnvelope(Source source, EntityKind kind, Entity entity) {
        EntityRef ref = entity.getRef();
        if (!entity.hasObservedAt()) {
            throw refused(ref, "the entity has no observed_at");
        }
        if (!entity.hasPayload()) {
            throw refused(ref, "the entity has no payload");
        }
        String payloadType = Fingerprints.typeName(entity.getPayload().getTypeUrl());
        if (!payloadType.equals(kind.getPayloadType())) {
            throw refused(ref, "the payload is " + payloadType + ", but kind " + kind.getKind() + " carries "
                    + kind.getPayloadType());
        }
        if (entity.hasLineage()) {
            throw refused(ref, "a connector's entity carries no lineage");
        }
        if (kind.getScoped() != entity.hasScope()) {
            throw refused(ref, kind.getScoped() ? "kind " + kind.getKind() + " is scoped, and the entity has no scope"
                    : "kind " + kind.getKind() + " is not scoped, and the entity has a scope");
        }
        EntityRef scope = entity.getScope();
        if (entity.hasScope() && (!scope.getConnectorId().equals(ref.getConnectorId())
                || !scope.getConnectionId().equals(source.connectionId()) || scope.getNativeId().isEmpty())) {
            throw refused(ref, "the scope must name an entity of the same connection");
        }
    }

    private static RefusedEntity refused(EntityRef ref, String message) {
        return new RefusedEntity(EntityError.newBuilder().setRef(ref)
                .setStatus(com.google.rpc.Status.newBuilder().setCode(Code.INVALID_ARGUMENT_VALUE)
                        .setMessage(message))
                .build());
    }

    /** The ledger's refusal of one entity as a refused entity; empty for any other failure. */
    private static Optional<RefusedEntity> conflict(EntityRef ref, StatusRuntimeException failure) {
        if (failure.getStatus().getCode() != Status.Code.FAILED_PRECONDITION) {
            return Optional.empty();
        }
        com.google.rpc.Status status = StatusProto.fromThrowable(failure);
        if (status == null) {
            return Optional.empty();
        }
        for (Any detail : status.getDetailsList()) {
            if (detail.is(ErrorInfo.class) && REFUSALS.contains(reason(detail))) {
                return Optional.of(new RefusedEntity(EntityError.newBuilder().setRef(ref).setStatus(status).build()));
            }
        }
        return Optional.empty();
    }

    private static String reason(Any detail) {
        try {
            return detail.unpack(ErrorInfo.class).getReason();
        } catch (InvalidProtocolBufferException e) {
            return "";
        }
    }
}
