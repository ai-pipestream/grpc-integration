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
import ai.pipestream.integration.v1.ListHookDueRequest;
import ai.pipestream.integration.v1.ListHookDueResponse;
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
import ai.pipestream.integration.v1.ProducerKind;
import ai.pipestream.integration.v1.RecordHookRunRequest;
import ai.pipestream.integration.v1.SourceGuard;
import com.google.protobuf.Descriptors.Descriptor;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Runs the POST hooks registered on EXTRACT (hook.proto). Each hook has a
 * worker of its own, which reads the rows of the connections the hook
 * applies to that it has still to run on (LedgerService.ListHookDue),
 * oldest change first, and invokes the hook on one at a time, with the
 * envelope of the row's current revision; when the payload store holds none
 * the entity is fetched again through its connector. Each derived change is
 * checked against the hook's emitted kinds, given its ref (the hook's id as
 * connector_id, the connection of the source), lineage, access,
 * fingerprints and revision, and recorded under a guard on the source as it
 * was when the hook started; its content is inline, or by the claim check
 * of the source. How the invocation ended is then recorded on the source
 * row (RecordHookRun), unless the row moved on meanwhile. An UNAVAILABLE or
 * RESOURCE_EXHAUSTED answer, a hook that refuses the core's call token, and
 * a timeout that is not the last the hook may have on the revision leave
 * the row due and pause the hook.
 */
final class PostHooks extends LedgerWorkers<PostHooks.Assignment> {

    /** How many invocations on one revision may time out, for a hook that names no max_attempts. */
    static final int DEFAULT_MAX_ATTEMPTS = 3;

    /** What a worker runs: the hook as registered and the connections whose rows it runs on. */
    record Assignment(HookRegistration hook, List<String> connections) {
    }

    /** The timeouts in a row of a hook on one revision. */
    private record Timeouts(String assetId, String revisionId, int count) {
    }

    private static final System.Logger LOG = System.getLogger(PostHooks.class.getName());

    private final Catalog catalog;
    private final Connectors connectors;
    private final EntityRecorder recorder;
    private final Refetches refetches;
    private final PayloadStore payloads;
    private final LedgerServiceGrpc.LedgerServiceBlockingStub ledger;
    private final LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledgerWrite;
    private final Supersedes supersedes;
    private final Duration defaultTimeout;
    private final Map<String, Timeouts> timeouts = new ConcurrentHashMap<>();

    /**
     * Creates the runner; no hook runs until {@link #start}.
     *
     * @param catalog where the hooks are registered and their types kept
     * @param connectors gives the connections and the channels to the hooks
     * @param recorder records the derived changes
     * @param refetches fetches an entity again whose envelope is missing
     * @param payloads holds the recorded envelopes
     * @param ledger reads the rows due and lists the outputs to supersede
     * @param ledgerWatch the ledger's async stub, watched for the rows written
     * @param ledgerWrite records how the invocations ended
     * @param defaultTimeout the deadline of a hook that names none
     * @param poll the longest time between two rounds
     */
    PostHooks(Catalog catalog, Connectors connectors, EntityRecorder recorder, Refetches refetches,
            PayloadStore payloads, LedgerServiceGrpc.LedgerServiceBlockingStub ledger,
            LedgerServiceGrpc.LedgerServiceStub ledgerWatch,
            LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledgerWrite, Duration defaultTimeout,
            Duration poll) {
        super("hook", ledgerWatch, poll);
        this.catalog = catalog;
        this.connectors = connectors;
        this.recorder = recorder;
        this.refetches = refetches;
        this.payloads = payloads;
        this.ledger = ledger;
        this.ledgerWrite = ledgerWrite;
        this.supersedes = new Supersedes(ledger, recorder);
        this.defaultTimeout = defaultTimeout;
    }

    /** Every POST hook, with the connections of its connector, or all of them when it names none. */
    @Override
    Map<String, Assignment> assignments() {
        Map<String, Assignment> assignments = new HashMap<>();
        for (HookRegistration hook : PreHooks.registered(catalog, "", Action.ACTION_EXTRACT,
                hook -> hook.getPhase() == HookPhase.HOOK_PHASE_POST)) {
            assignments.put(hook.getHookId(),
                    new Assignment(hook, SinkBindings.connections(catalog, hook.getConnectorId())));
        }
        timeouts.keySet().retainAll(assignments.keySet());
        return assignments;
    }

    /** Runs one hook on the rows of its connections that are due for it. */
    @Override
    void round(Worker worker, Assignment assignment) {
        HookRegistration hook = assignment.hook();
        for (String connectionId : assignment.connections()) {
            ListHookDueRequest.Builder due = ListHookDueRequest.newBuilder().setConnectionId(connectionId)
                    .setHookId(hook.getHookId()).setHookVersion(hook.getVersion())
                    .addAllKinds(hook.getKindsList()).setContentKeyed(hook.getContentKeyed())
                    .setAfterPosition(hook.getStartPosition());
            do {
                ListHookDueResponse page = ledger.listHookDue(due.build());
                for (Asset row : page.getAssetsList()) {
                    if (worker.superseded(assignment)) {
                        return;
                    }
                    run(hook, row);
                    worker.done();
                }
                due.setPageToken(page.getNextPageToken());
            } while (!due.getPageToken().isEmpty() && !worker.superseded(assignment));
        }
    }

    /** A recorded entity a hook runs on: its row and the envelope of the row's revision. */
    private record Subject(Asset row, Entity envelope) {
    }

    /**
     * Runs a hook on one row and records how that ended; a row that moved on
     * since it was listed is left to a later page.
     *
     * @throws RuntimeException when the row stays due and the hook is to pause
     */
    private void run(HookRegistration hook, Asset row) {
        Duration timeout = PreHooks.timeout(hook, defaultTimeout);
        Optional<Subject> found;
        try {
            found = subject(hook, row, timeout);
        } catch (Refetches.Unreadable e) {
            if (closed()) {
                throw e;
            }
            ended(hook, row, HookResult.HOOK_RESULT_FAILED, e.getMessage());
            return;
        }
        if (found.isEmpty()) {
            return;
        }
        Subject subject = found.get();
        try {
            if (invoke(hook, subject, timeout)) {
                ended(hook, subject.row(), HookResult.HOOK_RESULT_COMPLETED, "");
            }
        } catch (HookFailure e) {
            StatusRuntimeException failure = e.failure;
            if (closed() || waits(failure)) {
                throw failure;
            }
            if (failure.getStatus().getCode() != Status.Code.DEADLINE_EXCEEDED) {
                ended(hook, subject.row(), HookResult.HOOK_RESULT_FAILED, failure.getMessage());
                return;
            }
            String late = "no answer within " + timeout;
            int most = hook.getMaxAttempts() == 0 ? DEFAULT_MAX_ATTEMPTS : hook.getMaxAttempts();
            if (attempts(hook, subject.row()) < most) {
                timeouts.put(hook.getHookId(), new Timeouts(row.getAssetId(), row.getRevisionId(),
                        attempts(hook, subject.row())));
                throw new Overdue("hook " + hook.getHookId() + " gave " + late + " on " + row.getAssetId(), failure);
            }
            ended(hook, subject.row(), HookResult.HOOK_RESULT_TIMED_OUT, late);
        } catch (InvalidOutput e) {
            ended(hook, subject.row(), HookResult.HOOK_RESULT_FAILED, e.getMessage());
        }
    }

    /** The number of the invocation of a hook on a row's revision: one more than those that timed out on it. */
    private int attempts(HookRegistration hook, Asset row) {
        Timeouts before = timeouts.get(hook.getHookId());
        return before != null && before.assetId().equals(row.getAssetId())
                && before.revisionId().equals(row.getRevisionId()) ? before.count() + 1 : 1;
    }

    /** Records how a hook ended on a row for good; the ledger leaves it out when the row moved on. */
    private void ended(HookRegistration hook, Asset row, HookResult result, String error) {
        HookRun run = HookRun.newBuilder().setHookId(hook.getHookId()).setHookVersion(hook.getVersion())
                .setRevisionId(row.getRevisionId()).setContentRevisionId(row.getContentRevisionId())
                .setEndedAt(timestamp(Instant.now())).setResult(result).setErrorMessage(error)
                .setAttempts(attempts(hook, row)).build();
        ledgerWrite.recordHookRun(RecordHookRunRequest.newBuilder().setRef(row.getRef()).setHookRun(run)
                .setDeletedPosition(row.getDeletedPosition()).build());
        timeouts.remove(hook.getHookId());
        if (result != HookResult.HOOK_RESULT_COMPLETED) {
            LOG.log(System.Logger.Level.WARNING, "hook {0} ended {1} on {2}: {3}", hook.getHookId(), result,
                    row.getAssetId(), error);
        }
    }

    /**
     * Reads what a hook is given of a row that was listed due, fetching the
     * entity again when the payload store holds no envelope of its revision.
     *
     * @return the subject, or empty when the row moved on
     */
    private Optional<Subject> subject(HookRegistration hook, Asset listed, Duration timeout) {
        Optional<Subject> held = held(listed);
        if (held.isEmpty() || held.get().envelope() != null) {
            return held;
        }
        refetches.refetch(listed, timeout, "hook " + hook.getHookId());
        held = held(listed);
        if (held.isPresent() && held.get().envelope() == null) {
            throw new Refetches.Unreadable("the payload store holds no envelope of revision "
                    + listed.getRevisionId() + " and Fetch did not return it");
        }
        return held;
    }

    /** The row as it is now with the envelope of its revision, null for none; empty when it moved on. */
    private Optional<Subject> held(Asset listed) {
        return recorder.settled(listed.getRef(), () -> {
            Asset row = ledger.getAsset(GetAssetRequest.newBuilder().setRef(listed.getRef()).build()).getAsset();
            if (row.hasDeletedAt() || !row.getRevisionId().equals(listed.getRevisionId())
                    || row.getDeletedPosition() != listed.getDeletedPosition()) {
                return Optional.<Subject>empty();
            }
            return Optional.of(new Subject(row, payloads.get(row.getAssetId())
                    .filter(envelope -> envelope.getRevisionId().equals(row.getRevisionId()))
                    .map(ClaimChecks::byReference).orElse(null)));
        });
    }

    /**
     * Invokes a hook and records what it emits.
     *
     * @return true when it completed on the row as it still is
     * @throws HookFailure when the call failed
     * @throws InvalidOutput when the hook sent what it may not
     */
    private boolean invoke(HookRegistration hook, Subject subject, Duration timeout) {
        EntityRef ref = subject.row().getRef();
        InvokeRequest request = InvokeRequest.newBuilder().setHookId(hook.getHookId())
                .setAction(Action.ACTION_EXTRACT).setPhase(HookPhase.HOOK_PHASE_POST)
                .setConnectorId(ref.getConnectorId()).setConnectionId(ref.getConnectionId())
                .setRunId(subject.row().getRunId()).setSubject(subject.envelope())
                .setChainToken(UUID.randomUUID().toString()).build();
        Invocation invocation = new Invocation(hook, subject);
        Context.CancellableContext scope = call();
        Context previous = scope.attach();
        try {
            return invocation.read(request, timeout);
        } finally {
            scope.detach(previous);
            scope.cancel(null);
        }
    }

    /** A call to a hook that failed. */
    private static final class HookFailure extends RuntimeException {

        private static final long serialVersionUID = 1L;

        private final StatusRuntimeException failure;

        private HookFailure(StatusRuntimeException failure) {
            super(failure);
            this.failure = failure;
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
        private final String runId;
        private final Entity subject;
        private final SourceGuard guard;
        private final String nonce = UUID.randomUUID().toString();
        private final Set<String> emittedIds = new HashSet<>();
        private boolean stale;

        private Invocation(HookRegistration hook, Subject subject) {
            this.hook = hook;
            this.runId = subject.row().getRunId();
            this.subject = subject.envelope();
            this.guard = SourceGuard.newBuilder().setSource(this.subject.getRef())
                    .setRevisionId(subject.row().getRevisionId())
                    .setDeletedPosition(subject.row().getDeletedPosition()).build();
        }

        /**
         * Reads the hook's stream to its completed frame, recording each
         * derived change, and supersedes the hook's earlier outputs.
         *
         * @return false when the source moved on
         */
        private boolean read(InvokeRequest request, Duration timeout) {
            Iterator<InvokeResponse> frames = answered(() -> HookServiceGrpc
                    .newBlockingStub(connectors.channel(hook.getEndpoint()))
                    .withDeadlineAfter(timeout.toNanos(), TimeUnit.NANOSECONDS).invoke(request));
            while (answered(frames::hasNext)) {
                InvokeResponse frame = answered(frames::next);
                switch (frame.getOutputCase()) {
                    case CHANGE -> record(frame.getChange());
                    case COMPLETED -> {
                        if (stale || !supersedes.current(guard)) {
                            return false;
                        }
                        supersedes.run(runId, produced(), emittedIds, tombstone -> { });
                        return true;
                    }
                    default -> throw new InvalidOutput("a POST hook sent " + frame.getOutputCase()
                            + "; it may send only changes and completed");
                }
            }
            throw new InvalidOutput("the hook ended its stream without completed");
        }

        /** What the hook answers; a status of the hook is told apart from one of the ledger. */
        private static <T> T answered(Supplier<T> call) {
            try {
                return call.get();
            } catch (StatusRuntimeException e) {
                throw new HookFailure(e);
            }
        }

        private void record(Change emitted) {
            Change complete = complete(emitted);
            EntityRecorder.Recorded recorded;
            try {
                recorded = recorder.derived(runId, complete, guard);
            } catch (EntityRecorder.RefusedEntity e) {
                throw new InvalidOutput("derived " + complete.getEntity().getRef().getKind() + " "
                        + complete.getEntity().getRef().getNativeId() + ": " + e.getMessage());
            }
            emittedIds.add(recorded.row().getAssetId());
            stale |= recorded.staleSource();
        }

        /** The lineage of what this invocation emits, without the time and the depth. */
        private Lineage produced() {
            return Lineage.newBuilder().addDerivedFrom(EntityRevision.newBuilder()
                            .setRef(subject.getRef()).setRevisionId(subject.getRevisionId()))
                    .setProducedBy(Action.ACTION_EXTRACT).setProducerKind(ProducerKind.PRODUCER_KIND_HOOK)
                    .setProducerId(hook.getHookId()).setProducerVersion(hook.getVersion()).build();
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
                    .or(() -> catalog.messageType(connectorSchema(), name)).orElse(null);
            Entity.Builder completed = entity.toBuilder()
                    .setRef(ref.toBuilder().setConnectorId(hook.getHookId())
                            .setConnectionId(subject.getRef().getConnectionId()))
                    .setLineage(produced().toBuilder().setProducedAt(timestamp(Instant.now())).setDepth(1))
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
            return connectorSchema();
        }

        private String connectorSchema() {
            return connectors.registration(subject.getRef().getConnectorId()).getSchemaFingerprint();
        }
    }
}
