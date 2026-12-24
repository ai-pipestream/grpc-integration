package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.AclCompleteness;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityAccess;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.SinkDelivery;
import ai.pipestream.integration.v1.SourceAccession;
import com.google.protobuf.Any;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Builds the delivery of one ledger row to one sink binding: the change as
 * recorded at the row's current row_version, with the binding's settings and
 * secrets, the accession the binding last acknowledged (base), the
 * accessions of the lineage sources and, for a binding with resolve_access,
 * the guarding access-control entities. The envelope comes from the payload
 * store; content bytes it holds inline are left there, and the delivery
 * carries their claim check. An access refresh for a sink that needs no
 * payload for it carries what the row holds.
 */
final class DeliveryRequests {

    private final LedgerServiceGrpc.LedgerServiceBlockingStub ledger;
    private final PayloadStore payloads;

    /**
     * Creates the builder.
     *
     * @param ledger reads the rows of sources and access controls
     * @param payloads holds the recorded envelopes
     */
    DeliveryRequests(LedgerServiceGrpc.LedgerServiceBlockingStub ledger, PayloadStore payloads) {
        this.ledger = ledger;
        this.payloads = payloads;
    }

    /**
     * True when a binding has still to receive a row (LedgerService.ListUndelivered).
     *
     * @param row the row
     * @param binding the binding
     * @return whether the row is due for the binding
     */
    static boolean due(Asset row, SinkBinding binding) {
        if (binding.getKindsCount() > 0 && !binding.getKindsList().contains(row.getRef().getKind())) {
            return false;
        }
        SinkDelivery entry = entry(row, binding.getBindingId()).orElse(SinkDelivery.getDefaultInstance());
        long position = binding.getResolveAccess() ? row.getRowVersion() : row.getChangePosition();
        if (row.hasDeletedAt() && entry.getDeliveredRowVersion() == 0) {
            return false;
        }
        return position > binding.getStartPosition() && position > entry.getDeliveredRowVersion()
                && position > entry.getFailedRowVersion();
    }

    /**
     * True when a derived row must wait: a row it derives from, of a
     * connection the binding delivers, is still due for the binding.
     *
     * @param row the row
     * @param binding the binding
     * @param connections the connections the binding delivers
     * @return whether to hold the row back
     */
    boolean held(Asset row, SinkBinding binding, List<String> connections) {
        for (EntityRevision source : row.getLineage().getDerivedFromList()) {
            if (!connections.contains(source.getRef().getConnectionId())) {
                continue;
            }
            Optional<Asset> sourceRow = asset(source.getRef());
            if (sourceRow.isPresent() && due(sourceRow.get(), binding)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Builds the delivery of a row.
     *
     * @param deliveryId the id of the delivery within its stream
     * @param row the row, due for the binding
     * @param binding the binding
     * @param secrets the binding's stored secrets
     * @param refreshesAccess SinkDescriptor.refreshes_access: an access refresh is built from the row alone
     * @return the request, or empty when it needs the envelope of the row's revision and the payload
     *     store holds none
     */
    Optional<DeliverRequest> request(String deliveryId, Asset row, SinkBinding binding, Any secrets,
            boolean refreshesAccess) {
        Change.Builder change = Change.newBuilder().setChangeId(row.getAssetId() + "@" + row.getRowVersion())
                .setCursor(row.getCursor()).setSelfWrite(row.getSelfWrite()).setRowVersion(row.getRowVersion())
                .setSource(row.hasLineage() ? ChangeSource.CHANGE_SOURCE_DERIVED : ChangeSource.CHANGE_SOURCE_UNSPECIFIED);
        if (row.hasObservedAt()) {
            change.setOccurredAt(row.getObservedAt());
        }
        SinkDelivery last = entry(row, binding.getBindingId()).orElse(SinkDelivery.getDefaultInstance());
        Entity entity;
        if (row.hasDeletedAt()) {
            change.setOperation(ChangeOperation.CHANGE_OPERATION_DELETE);
            entity = Entity.newBuilder().setRef(row.getRef()).build();
        } else if (refreshesAccess && last.getDeliveredRowVersion() >= row.getChangePosition()) {
            change.setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT).setAccessOnly(true);
            entity = withoutPayload(row);
        } else {
            Optional<Entity> stored = payloads.get(row.getAssetId())
                    .filter(envelope -> envelope.getRevisionId().equals(row.getRevisionId()));
            if (stored.isEmpty()) {
                return Optional.empty();
            }
            entity = ClaimChecks.byReference(stored.get());
            change.setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT)
                    .setAccessOnly(last.getDeliveredRowVersion() > 0
                            && last.getRevisionId().equals(row.getRevisionId()));
        }
        DeliverRequest.Builder request = DeliverRequest.newBuilder().setDeliveryId(deliveryId)
                .setBindingId(binding.getBindingId()).setRunId(row.getRunId());
        if (binding.hasSettings()) {
            request.setSettings(binding.getSettings());
        }
        if (!secrets.equals(Any.getDefaultInstance())) {
            request.setSecrets(secrets);
        }
        if (last.hasAccession()) {
            request.setBase(last.getAccession());
        }
        for (EntityRevision source : entity.getLineage().getDerivedFromList()) {
            SourceAccession.Builder accession = SourceAccession.newBuilder().setRevision(source);
            asset(source.getRef()).flatMap(sourceRow -> entry(sourceRow, binding.getBindingId()))
                    .filter(delivered -> delivered.getRevisionId().equals(source.getRevisionId())
                            && delivered.hasAccession())
                    .ifPresent(delivered -> accession.setAccession(delivered.getAccession()));
            request.addSources(accession);
        }
        if (binding.getResolveAccess() && entity.hasAccess()) {
            entity = resolveAccess(entity, request);
        }
        return Optional.of(request.setChange(change.setEntity(entity)).build());
    }

    /** The entity of an access refresh: what identifies the row, its place and its access. */
    private static Entity withoutPayload(Asset row) {
        Entity.Builder entity = Entity.newBuilder().setRef(row.getRef()).setRevisionId(row.getRevisionId())
                .setContentRevisionId(row.getContentRevisionId());
        if (row.hasScope()) {
            entity.setScope(row.getScope());
        }
        if (row.hasLineage()) {
            entity.setLineage(row.getLineage());
        }
        if (row.hasAccess()) {
            entity.setAccess(row.getAccess());
        }
        return entity.build();
    }

    /**
     * Adds the guarding access-control entities to a delivery; a control that
     * was never recorded is left out and makes the access that names it UNAVAILABLE.
     *
     * @return the entity with the completeness of its access as delivered
     */
    private Entity resolveAccess(Entity entity, DeliverRequest.Builder request) {
        Set<String> added = new LinkedHashSet<>();
        EntityAccess.Builder access = entity.getAccess().toBuilder();
        if (!resolve(access.getControlsList(), request, added)) {
            access.setCompleteness(AclCompleteness.ACL_COMPLETENESS_UNAVAILABLE);
        }
        for (int i = 0; i < access.getAllOfCount(); i++) {
            EntityAccess ancestor = access.getAllOf(i);
            if (!resolve(ancestor.getControlsList(), request, added)) {
                access.setAllOf(i, ancestor.toBuilder()
                        .setCompleteness(AclCompleteness.ACL_COMPLETENESS_UNAVAILABLE));
            }
        }
        return entity.toBuilder().setAccess(access).build();
    }

    /** Adds the controls to the delivery once each; false when one was never recorded. */
    private boolean resolve(List<EntityRef> controls, DeliverRequest.Builder request, Set<String> added) {
        boolean complete = true;
        for (EntityRef control : controls) {
            Optional<Asset> row = asset(control);
            if (row.isEmpty()) {
                complete = false;
                continue;
            }
            if (!added.add(row.get().getAssetId())) {
                continue;
            }
            if (row.get().hasDeletedAt()) {
                request.addDeletedAccessControls(control);
                continue;
            }
            Optional<Entity> envelope = payloads.get(row.get().getAssetId());
            if (envelope.isPresent()) {
                request.addAccessControls(ClaimChecks.byReference(envelope.get()));
            } else {
                complete = false;
            }
        }
        return complete;
    }

    private Optional<Asset> asset(EntityRef ref) {
        try {
            Asset row = ledger.getAsset(GetAssetRequest.newBuilder().setRef(ref).build()).getAsset();
            return row.getRevisionId().isEmpty() && !row.hasDeletedAt() ? Optional.empty() : Optional.of(row);
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() == Status.Code.NOT_FOUND) {
                return Optional.empty();
            }
            throw e;
        }
    }

    private static Optional<SinkDelivery> entry(Asset row, String bindingId) {
        return row.getDeliveriesList().stream().filter(entry -> entry.getBindingId().equals(bindingId)).findFirst();
    }
}
