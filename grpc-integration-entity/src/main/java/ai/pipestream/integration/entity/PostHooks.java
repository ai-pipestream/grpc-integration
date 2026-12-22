package ai.pipestream.integration.entity;

import ai.pipestream.integration.catalog.Catalog;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityAccess;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.HookFailurePolicy;
import ai.pipestream.integration.v1.HookOutcome;
import ai.pipestream.integration.v1.HookPhase;
import ai.pipestream.integration.v1.HookRegistration;
import ai.pipestream.integration.v1.HookResult;
import ai.pipestream.integration.v1.HookRun;
import ai.pipestream.integration.v1.HookServiceGrpc;
import ai.pipestream.integration.v1.InvokeRequest;
import ai.pipestream.integration.v1.InvokeResponse;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.Lineage;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ListAssetsResponse;
import ai.pipestream.integration.v1.ProducerKind;
import ai.pipestream.integration.v1.RecordHookRunRequest;
import ai.pipestream.integration.v1.SourceGuard;
import com.google.protobuf.Any;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import io.grpc.Context;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Runs the POST hooks on a recorded connector change. A hook registered on
 * EXTRACT for the connector and the entity's kind runs on each upsert that
 * wrote or replayed the row's current revision, unless the change is a
 * self_write or access_only, or the hook's last completed run on the row
 * (Asset.hook_runs) was on the same revision under the same version (the
 * same content revision for a content_keyed hook). Each derived change is
 * checked against the hook's emitted kinds, given its lineage, access,
 * fingerprints and revision, and recorded under a guard on the source as it
 * was when the hook started; its content is inline, or by the claim check
 * of the source. The completed run is then recorded on the
 * source row. A hook that fails stops the action unless its failure policy
 * is CONTINUE.
 */
final class PostHooks {

    /**
     * The action whose changes the hooks run on.
     *
     * @param action EXTRACT, WATCH or CUSTOM
     * @param request the facade request that started it
     */
    record Trigger(Action action, Message request) {
    }

    /**
     * What the hooks on one change produced.
     *
     * @param outcomes how each hook ended
     * @param derived each derived change as recorded
     */
    record Results(Consumer<HookOutcome> outcomes, Consumer<Change> derived) {
    }

    private final Catalog catalog;
    private final EntityRecorder recorder;
    private final LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledgerWrite;
    private final LedgerServiceGrpc.LedgerServiceBlockingStub ledger;
    private final Function<String, ManagedChannel> channels;
    private final Duration defaultTimeout;

    /**
     * Creates the runner.
     *
     * @param catalog where the hooks are registered and their types kept
     * @param recorder records the derived changes
     * @param ledgerWrite records the completed runs
     * @param ledger reads the source row and lists the outputs to supersede
     * @param channels gives the channel to a hook's endpoint
     * @param defaultTimeout the deadline of a hook that names none
     */
    PostHooks(Catalog catalog, EntityRecorder recorder,
            LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledgerWrite,
            LedgerServiceGrpc.LedgerServiceBlockingStub ledger,
            Function<String, ManagedChannel> channels, Duration defaultTimeout) {
        this.catalog = catalog;
        this.recorder = recorder;
        this.ledgerWrite = ledgerWrite;
        this.ledger = ledger;
        this.channels = channels;
        this.defaultTimeout = defaultTimeout;
    }

    /**
     * Runs the POST hooks due on one recorded change.
     *
     * @param trigger the action the change came from
     * @param source what the change was recorded under; derived rows are recorded under its run
     * @param recorded the change as recorded, with its row
     * @param results takes each outcome and each derived change as recorded
     * @throws StatusRuntimeException FAILED_PRECONDITION / HOOK_FAILED when a
     *     hook that fails the action failed or timed out
     */
    void run(Trigger trigger, EntityRecorder.Source source, EntityRecorder.Recorded recorded, Results results) {
        Change change = recorded.change();
        if (change.getOperation() != ChangeOperation.CHANGE_OPERATION_UPSERT || recorded.late()
                || change.getSelfWrite() || change.getAccessOnly() || recorded.row().hasDeletedAt()) {
            return;
        }
        String connectorId = source.registration().getConnector().getConnectorId();
        String kind = change.getEntity().getRef().getKind();
        for (HookRegistration hook : PreHooks.registered(catalog, connectorId, Action.ACTION_EXTRACT,
                hook -> hook.getPhase() == HookPhase.HOOK_PHASE_POST
                        && (hook.getKindsCount() == 0 || hook.getKindsList().contains(kind)))) {
            if (ranOn(hook, recorded.row())) {
                continue;
            }
            HookOutcome outcome = invoke(hook, trigger, source, recorded, results.derived());
            results.outcomes().accept(outcome);
            if (outcome.getResult() != HookResult.HOOK_RESULT_COMPLETED
                    && hook.getFailurePolicy() != HookFailurePolicy.HOOK_FAILURE_POLICY_CONTINUE) {
                throw EntityErrors.reasoned(Status.Code.FAILED_PRECONDITION, EntityErrors.HOOK_FAILED,
                        "hook " + hook.getHookId() + " failed on " + kind + " "
                                + change.getEntity().getRef().getNativeId() + ": " + outcome.getErrorMessage(),
                        Map.of("hook_id", hook.getHookId()));
            }
        }
    }

    /** True when the hook's last completed run on the row was on its current revision, under its version. */
    private static boolean ranOn(HookRegistration hook, Asset row) {
        for (HookRun run : row.getHookRunsList()) {
            if (run.getHookId().equals(hook.getHookId()) && run.getHookVersion().equals(hook.getVersion())) {
                return hook.getContentKeyed() && !row.getContentRevisionId().isEmpty()
                        ? run.getContentRevisionId().equals(row.getContentRevisionId())
                        : run.getRevisionId().equals(row.getRevisionId());
            }
        }
        return false;
    }

    private HookOutcome invoke(HookRegistration hook, Trigger trigger, EntityRecorder.Source source,
            EntityRecorder.Recorded recorded, Consumer<Change> derived) {
        Entity subject = recorded.change().getEntity();
        HookOutcome.Builder outcome = HookOutcome.newBuilder().setHookId(hook.getHookId())
                .setPhase(HookPhase.HOOK_PHASE_POST).setSubject(EntityRevision.newBuilder()
                        .setRef(subject.getRef()).setRevisionId(subject.getRevisionId()));
        Duration timeout = PreHooks.timeout(hook, defaultTimeout);
        InvokeRequest request = InvokeRequest.newBuilder().setHookId(hook.getHookId()).setAction(trigger.action())
                .setPhase(HookPhase.HOOK_PHASE_POST).setConnectorId(subject.getRef().getConnectorId())
                .setConnectionId(source.connectionId()).setRunId(source.runId())
                .setActionRequest(Any.pack(trigger.request())).setSubject(subject)
                .setChainToken(UUID.randomUUID().toString()).build();
        Invocation invocation = new Invocation(hook, trigger, source, recorded, derived);
        Context.CancellableContext scope = Context.current().withCancellation();
        try {
            return scope.call(() -> invocation.read(request, timeout, outcome));
        } catch (StatusRuntimeException e) {
            boolean late = e.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED;
            return outcome.setEmitted(invocation.emitted)
                    .setResult(late ? HookResult.HOOK_RESULT_TIMED_OUT : HookResult.HOOK_RESULT_FAILED)
                    .setErrorMessage(late ? "no answer within " + timeout : e.getStatus().toString()).build();
        } catch (InvalidOutput e) {
            return outcome.setEmitted(invocation.emitted).setResult(HookResult.HOOK_RESULT_FAILED)
                    .setErrorMessage(e.getMessage()).build();
        } catch (Exception e) {
            throw new IllegalStateException("hook " + hook.getHookId() + " could not be called", e);
        } finally {
            scope.cancel(null);
        }
    }

    /** A derived change the core refuses: the hook's invocation fails. */
    private static final class InvalidOutput extends RuntimeException {

        private static final long serialVersionUID = 1L;

        private InvalidOutput(String message) {
            super(message);
        }
    }

    /** One call of a POST hook on one subject. */
    private final class Invocation {

        private final HookRegistration hook;
        private final Trigger trigger;
        private final EntityRecorder.Source source;
        private final Entity subject;
        private final SourceGuard guard;
        private final Consumer<Change> derived;
        private final String nonce = UUID.randomUUID().toString();
        private final Set<String> emittedIds = new HashSet<>();
        private int emitted;
        private boolean stale;

        private Invocation(HookRegistration hook, Trigger trigger, EntityRecorder.Source source,
                EntityRecorder.Recorded recorded, Consumer<Change> derived) {
            this.hook = hook;
            this.trigger = trigger;
            this.source = source;
            this.subject = recorded.change().getEntity();
            this.guard = SourceGuard.newBuilder().setSource(subject.getRef())
                    .setRevisionId(recorded.row().getRevisionId())
                    .setDeletedPosition(recorded.row().getDeletedPosition()).build();
            this.derived = derived;
        }

        /** Reads the hook's stream to its completed frame, recording each derived change. */
        private HookOutcome read(InvokeRequest request, Duration timeout, HookOutcome.Builder outcome) {
            Iterator<InvokeResponse> frames = HookServiceGrpc.newBlockingStub(channels.apply(hook.getEndpoint()))
                    .withDeadlineAfter(timeout.toNanos(), TimeUnit.NANOSECONDS).invoke(request);
            while (frames.hasNext()) {
                InvokeResponse frame = frames.next();
                switch (frame.getOutputCase()) {
                    case CHANGE -> record(frame.getChange());
                    case COMPLETED -> {
                        completed();
                        return outcome.setResult(HookResult.HOOK_RESULT_COMPLETED).setEmitted(emitted).build();
                    }
                    default -> throw new InvalidOutput("a POST hook sent " + frame.getOutputCase()
                            + "; it may send only changes and completed");
                }
            }
            throw new InvalidOutput("the hook ended its stream without completed");
        }

        private void record(Change emittedChange) {
            Change complete = complete(emittedChange);
            EntityRecorder.Recorded recorded;
            try {
                recorded = recorder.derived(source.runId(), complete, guard);
            } catch (EntityRecorder.RefusedEntity e) {
                throw new InvalidOutput("derived " + complete.getEntity().getRef().getKind() + " "
                        + complete.getEntity().getRef().getNativeId() + ": " + e.getMessage());
            }
            emitted++;
            emittedIds.add(recorded.row().getAssetId());
            stale |= recorded.staleSource();
            derived.accept(recorded.change());
        }

        /**
         * Supersedes the hook's earlier outputs and records the completed run
         * on the source row, unless the source moved on.
         */
        private void completed() {
            if (stale || !sourceCurrent()) {
                return;
            }
            supersede();
            ledgerWrite.recordHookRun(RecordHookRunRequest.newBuilder().setRef(subject.getRef())
                    .setHookRun(HookRun.newBuilder().setHookId(hook.getHookId()).setHookVersion(hook.getVersion())
                            .setRevisionId(guard.getRevisionId())
                            .setContentRevisionId(subject.getContentRevisionId()).setCompletedAt(now()))
                    .setDeletedPosition(guard.getDeletedPosition()).build());
        }

        /** True while the source row is live at the revision the hook ran on. */
        private boolean sourceCurrent() {
            Asset row = ledger.getAsset(GetAssetRequest.newBuilder().setRef(subject.getRef()).build()).getAsset();
            return !row.hasDeletedAt() && row.getRevisionId().equals(guard.getRevisionId());
        }

        /** Tombstones the live outputs of the hook derived from the source entity that this run did not emit. */
        private void supersede() {
            String token = "";
            do {
                ListAssetsResponse page = ledger.listAssets(ListAssetsRequest.newBuilder()
                        .setConnectionId(subject.getRef().getConnectionId()).setDerivedFrom(subject.getRef())
                        .setProducerId(hook.getHookId()).setPageToken(token).build());
                for (Asset row : page.getAssetsList()) {
                    if (!row.hasDeletedAt() && !emittedIds.contains(row.getAssetId())) {
                        tombstone(row);
                    }
                }
                token = page.getNextPageToken();
            } while (!token.isEmpty());
        }

        private void tombstone(Asset row) {
            Timestamp at = now();
            Change tombstone = Change.newBuilder().setChangeId(source.runId() + "/supersede/" + row.getAssetId())
                    .setOperation(ChangeOperation.CHANGE_OPERATION_DELETE).setSource(ChangeSource.CHANGE_SOURCE_DERIVED)
                    .setOccurredAt(at).setEntity(Entity.newBuilder().setRef(row.getRef())
                            .setLineage(Lineage.newBuilder().addDerivedFrom(EntityRevision.newBuilder()
                                            .setRef(subject.getRef()).setRevisionId(subject.getRevisionId()))
                                    .setProducedBy(trigger.action()).setProducerKind(ProducerKind.PRODUCER_KIND_HOOK)
                                    .setProducerId(hook.getHookId()).setProducerVersion(hook.getVersion())
                                    .setProducedAt(at).setDepth(row.getLineage().getDepth())))
                    .build();
            recorder.supersede(source.runId(), tombstone).forEach(marked -> derived.accept(marked.change()));
        }

        /** Checks a derived change and fills what the core sets on it. */
        private Change complete(Change change) {
            Entity entity = change.getEntity();
            EntityRef ref = entity.getRef();
            if (change.getOperation() != ChangeOperation.CHANGE_OPERATION_UPSERT) {
                throw new InvalidOutput("a POST hook emits upserts only");
            }
            EntityKind kind = hook.getEmitsList().stream().filter(emits -> emits.getKind().equals(ref.getKind()))
                    .findFirst().orElseThrow(() -> new InvalidOutput("hook " + hook.getHookId()
                            + " emits no kind " + ref.getKind()));
            if (ref.getNativeId().isEmpty()) {
                throw new InvalidOutput("a derived entity needs a native_id");
            }
            String payloadType = Fingerprints.typeName(entity.getPayload().getTypeUrl());
            if (!payloadType.equals(kind.getPayloadType())) {
                throw new InvalidOutput("the payload is " + payloadType + ", but kind " + kind.getKind()
                        + " carries " + kind.getPayloadType());
            }
            if (entity.getContent().hasReference() && !(subject.getContent().hasReference()
                    && entity.getContent().getReference().equals(subject.getContent().getReference()))) {
                throw new InvalidOutput("the content.reference of derived " + kind.getKind() + " " + ref.getNativeId()
                        + " is not the claim check of its source; a hook emits content of its own inline");
            }
            String schema = schemaFingerprint(kind.getPayloadType());
            Function<String, Descriptor> types = name -> catalog.messageType(schema, name)
                    .or(() -> catalog.messageType(source.registration().getSchemaFingerprint(), name)).orElse(null);
            Entity.Builder completed = entity.toBuilder()
                    .setRef(ref.toBuilder().setConnectorId(subject.getRef().getConnectorId())
                            .setConnectionId(subject.getRef().getConnectionId()))
                    .setLineage(Lineage.newBuilder().addDerivedFrom(EntityRevision.newBuilder()
                                    .setRef(subject.getRef()).setRevisionId(subject.getRevisionId()))
                            .setProducedBy(trigger.action()).setProducerKind(ProducerKind.PRODUCER_KIND_HOOK)
                            .setProducerId(hook.getHookId()).setProducerVersion(hook.getVersion())
                            .setProducedAt(now()).setDepth(1))
                    .setSchemaFingerprint(schema).clearFingerprint().clearOptionsFingerprint().clearAccess();
            if (subject.hasAccess()) {
                completed.setAccess(EntityAccess.newBuilder().addAllOf(subject.getAccess()));
            }
            try {
                completed.setFingerprint(Fingerprints.entity(completed.build(), types));
            } catch (IllegalArgumentException e) {
                throw new InvalidOutput("kind " + kind.getKind() + ": " + e.getMessage());
            }
            if (completed.getRevisionId().isEmpty()) {
                completed.setRevisionId(Fingerprints.derivedRevision(completed.getLineage(),
                        hook.getNonDeterministic() ? nonce : ""));
            }
            Change.Builder done = change.toBuilder().setEntity(completed).setSource(ChangeSource.CHANGE_SOURCE_DERIVED)
                    .clearSelfWrite().clearAccessOnly().clearRowVersion();
            if (!done.hasOccurredAt()) {
                done.setOccurredAt(completed.getLineage().getProducedAt());
            }
            return done.build();
        }

        /** The descriptor set the payload type comes from: the hook's own when it holds it, else the connector's. */
        private String schemaFingerprint(String payloadType) {
            if (hook.getTypes().getFileCount() > 0) {
                String own = Catalog.schemaFingerprint(hook.getTypes());
                Optional<Descriptor> found = catalog.messageType(own, payloadType);
                if (found.isPresent()) {
                    return own;
                }
            }
            return source.registration().getSchemaFingerprint();
        }
    }

    private static Timestamp now() {
        Instant now = Instant.now();
        return Timestamp.newBuilder().setSeconds(now.getEpochSecond()).setNanos(now.getNano()).build();
    }
}
