package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetPhase;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.DeliveryAck;
import ai.pipestream.integration.v1.EntityAccess;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.HookRun;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.SinkDelivery;
import ai.pipestream.integration.v1.SourceGuard;
import ai.pipestream.integration.v1.UndeliveredFilter;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.Timestamp;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * In-memory ledger: rows, their history, checkpoints and the one sequence
 * of positions, with the rules of {@code LedgerWriteService}. Every call is
 * atomic. Nothing survives the process.
 */
public final class Ledger {

    /** Rows a page holds when the request names no size. */
    private static final int DEFAULT_PAGE_SIZE = 500;

    private final InstantSource clock;
    private final ReentrantLock lock = new ReentrantLock();
    private final TreeMap<String, Asset> rows = new TreeMap<>();
    private final Map<String, List<Asset>> history = new HashMap<>();
    private final Map<String, Checkpoint> checkpoints = new HashMap<>();
    private final CopyOnWriteArrayList<Consumer<Asset>> watchers = new CopyOnWriteArrayList<>();
    private long position;

    /** Creates an empty ledger on the system clock. */
    public Ledger() {
        this(InstantSource.system());
    }

    /**
     * Creates an empty ledger.
     *
     * @param clock source of the timestamps the ledger fills
     */
    public Ledger(InstantSource clock) {
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /** What one RecordAsset call did. */
    record Recorded(Asset asset, boolean written, boolean accessWritten, boolean late,
            boolean staleSource) {
    }

    /** One row a delete or a reconcile marked. */
    record Deleted(Asset asset, boolean cascaded) {
    }

    /** One page of rows. */
    record Page(List<Asset> assets, String nextPageToken) {
    }

    /** One page of refreshed rows. */
    record Refreshed(List<Asset> assets, boolean more) {
    }

    /** A checkpoint after a merge, with the scopes whose cursor was left out. */
    record Merged(Checkpoint checkpoint, List<EntityRef> skippedScopes) {
    }

    /** A registered watcher: the rows at registration and the way to end it. */
    record Watching(List<Asset> snapshot, Runnable cancel) {
    }

    /** A row after a hook run was offered. */
    record HookRecorded(Asset asset, boolean recorded) {
    }

    /** Takes a new position. */
    long takePosition() {
        lock.lock();
        try {
            return ++position;
        } finally {
            lock.unlock();
        }
    }

    /** Looks up one row. */
    Optional<Asset> get(EntityRef ref) {
        String id = AssetIds.of(ref);
        lock.lock();
        try {
            return Optional.ofNullable(rows.get(id));
        } finally {
            lock.unlock();
        }
    }

    /** Records one observation under the RecordAsset rules. */
    Recorded record(Asset request, Optional<SourceGuard> guard) {
        String id = AssetIds.of(request.getRef());
        if (request.getRevisionId().isEmpty()) {
            throw LedgerErrors.invalid("asset.revision_id is required");
        }
        Asset incoming = observed(request, id);
        lock.lock();
        try {
            long at = ++position;
            Timestamp now = now();
            Asset row = rows.get(id);
            if (row != null) {
                row = seen(row, incoming.getRunId(), at, now);
                rows.put(id, row);
            }
            if (guard.isPresent() && staleSource(guard.get())) {
                remember(id, incoming);
                if (row != null) {
                    publish(row);
                }
                return new Recorded(row == null ? incoming : row, false, false, false, true);
            }
            if (row == null) {
                Asset created = withAccess(fresh(null, incoming, id, at, now), incoming, at).asset();
                return stored(created, true, false);
            }
            if (isLate(incoming, row)) {
                remember(id, incoming);
                publish(row);
                return new Recorded(row, false, false, true, false);
            }
            boolean deleted = row.getStatus() == AssetStatus.ASSET_STATUS_DELETED;
            boolean sameRevision = !deleted && row.getRevisionId().equals(incoming.getRevisionId());
            if (deleted || !sameRevision || (row.getPartial() && !incoming.getPartial())) {
                Asset written = withAccess(fresh(row, incoming, id, at, now), incoming, at).asset();
                return stored(written, true, false);
            }
            if (!incoming.getPartial() && !row.getFingerprint().equals(incoming.getFingerprint())) {
                publish(row);
                throw LedgerErrors.revisionConflict(id, incoming.getRevisionId());
            }
            // A replay, or a partial envelope of the current revision.
            Asset.Builder replayed = row.toBuilder();
            if (incoming.hasObservedAt() && later(incoming.getObservedAt(), row)) {
                replayed.setObservedAt(incoming.getObservedAt());
            }
            boolean replay = incoming.getPartial() == row.getPartial()
                    && incoming.getFingerprint().equals(row.getFingerprint());
            if (!replay) {
                remember(id, incoming);
            }
            AccessApplied applied = withAccess(replayed.build(), incoming, at);
            rows.put(id, applied.asset());
            publish(applied.asset());
            return new Recorded(applied.asset(), false, applied.changed(), false, false);
        } finally {
            lock.unlock();
        }
    }

    /** Marks a live row as seen by a run. */
    boolean markSeen(EntityRef ref, String runId) {
        String id = AssetIds.of(ref);
        lock.lock();
        try {
            Asset row = rows.get(id);
            if (row == null || row.getStatus() == AssetStatus.ASSET_STATUS_DELETED) {
                return false;
            }
            Asset marked = seen(row, runId, ++position, now());
            rows.put(id, marked);
            publish(marked);
            return true;
        } finally {
            lock.unlock();
        }
    }

    /** Refreshes the stale rows one control guards, or all of a connection. */
    Refreshed refreshAccess(Optional<EntityRef> control, String connectionId, int pageSize) {
        String controlId = control.map(AssetIds::of).orElse("");
        if (control.isEmpty() && connectionId.isEmpty()) {
            throw LedgerErrors.invalid("connection_id is required when control is unset");
        }
        int limit = pageSize > 0 ? pageSize : DEFAULT_PAGE_SIZE;
        lock.lock();
        try {
            List<Asset> refreshed = new ArrayList<>();
            boolean more = false;
            for (Asset row : List.copyOf(rows.values())) {
                if (row.getStatus() == AssetStatus.ASSET_STATUS_DELETED || !row.hasAccess()) {
                    continue;
                }
                if (control.isEmpty() && !row.getRef().getConnectionId().equals(connectionId)) {
                    continue;
                }
                if (!stale(row, controlId)) {
                    continue;
                }
                if (refreshed.size() == limit) {
                    more = true;
                    break;
                }
                long at = ++position;
                Asset next = row.toBuilder().setRowVersion(at).setAccessPosition(at).build();
                rows.put(next.getAssetId(), next);
                publish(next);
                refreshed.add(next);
            }
            return new Refreshed(refreshed, more);
        } finally {
            lock.unlock();
        }
    }

    /** Marks one row deleted, with the cascades. */
    List<Deleted> delete(EntityRef ref, String runId, String cursor, Optional<Timestamp> observedAt) {
        String id = AssetIds.of(ref);
        lock.lock();
        try {
            Asset row = rows.get(id);
            Timestamp now = now();
            if (row == null) {
                if (observedAt.isPresent()) {
                    long at = ++position;
                    rows.put(id, Asset.newBuilder()
                            .setAssetId(id)
                            .setRef(ref)
                            .setPhase(AssetPhase.ASSET_PHASE_DELETE)
                            .setStatus(AssetStatus.ASSET_STATUS_DELETED)
                            .setRunId(runId)
                            .setCursor(cursor)
                            .setDeletedAt(now)
                            .setObservedAt(observedAt.get())
                            .setRowVersion(at)
                            .setChangePosition(at)
                            .setDeletedPosition(at)
                            .build());
                }
                return List.of();
            }
            if (row.getStatus() == AssetStatus.ASSET_STATUS_DELETED) {
                if (observedAt.isPresent() && later(observedAt.get(), row)) {
                    rows.put(id, row.toBuilder().setObservedAt(observedAt.get()).build());
                }
                return List.of();
            }
            if (observedAt.isPresent() && row.hasObservedAt()
                    && compare(observedAt.get(), row.getObservedAt()) < 0) {
                return List.of();
            }
            List<Deleted> marked = new ArrayList<>();
            cascade(row, false, runId, cursor, observedAt, now, marked);
            return marked;
        } finally {
            lock.unlock();
        }
    }

    /** Marks the rows a sweep listed in full and no run has seen since. */
    List<Deleted> reconcile(String connectionId, String runId, List<String> kinds,
            Optional<EntityRef> scope, long beginPosition, Optional<Timestamp> observedAt) {
        if (connectionId.isEmpty()) {
            throw LedgerErrors.invalid("connection_id is required");
        }
        if (kinds.isEmpty()) {
            throw LedgerErrors.invalid("kinds is required");
        }
        if (beginPosition <= 0) {
            throw LedgerErrors.invalid("begin_position is required");
        }
        Set<String> wanted = Set.copyOf(kinds);
        lock.lock();
        try {
            Timestamp now = now();
            List<Deleted> marked = new ArrayList<>();
            for (Asset candidate : List.copyOf(rows.values())) {
                Asset row = rows.get(candidate.getAssetId());
                if (row.getStatus() == AssetStatus.ASSET_STATUS_DELETED
                        || row.hasLineage()
                        || !row.getRef().getConnectionId().equals(connectionId)
                        || !wanted.contains(row.getRef().getKind())
                        || row.getSeenPosition() >= beginPosition) {
                    continue;
                }
                boolean inScope = scope.isPresent()
                        ? row.hasScope() && row.getScope().equals(scope.get())
                        : !row.hasScope();
                if (inScope) {
                    cascade(row, false, runId, "", observedAt, now, marked);
                }
            }
            return marked;
        } finally {
            lock.unlock();
        }
    }

    /** Merges a pass's cursors into the checkpoint of its connection. */
    Merged putCheckpoint(Checkpoint incoming, long beginPosition) {
        if (incoming.getConnectionId().isEmpty()) {
            throw LedgerErrors.invalid("checkpoint.connection_id is required");
        }
        if (incoming.getRunId().isEmpty()) {
            throw LedgerErrors.invalid("checkpoint.run_id is required");
        }
        if (beginPosition <= 0) {
            throw LedgerErrors.invalid("begin_position is required");
        }
        lock.lock();
        try {
            Checkpoint stored = checkpoints.get(incoming.getConnectionId());
            TreeMap<String, ScopeCursor> cursors = new TreeMap<>();
            if (stored != null) {
                stored.getCursorsList().forEach(cursor -> cursors.put(scopeKey(cursor), cursor));
            }
            List<EntityRef> skipped = new ArrayList<>();
            for (ScopeCursor cursor : incoming.getCursorsList()) {
                String key = scopeKey(cursor);
                Asset scopeRow = key.isEmpty() ? null : rows.get(key);
                if (scopeRow != null && scopeRow.getDeletedPosition() > beginPosition) {
                    skipped.add(cursor.getScope());
                } else {
                    cursors.put(key, cursor);
                }
            }
            Checkpoint merged = Checkpoint.newBuilder()
                    .setConnectionId(incoming.getConnectionId())
                    .addAllCursors(cursors.values())
                    .setRunId(incoming.getRunId())
                    .setUpdatedAt(now())
                    .build();
            checkpoints.put(merged.getConnectionId(), merged);
            return new Merged(merged, skipped);
        } finally {
            lock.unlock();
        }
    }

    /** Reads the checkpoint of a connection; empty cursors when none is stored. */
    Checkpoint checkpoint(String connectionId) {
        lock.lock();
        try {
            Checkpoint stored = checkpoints.get(connectionId);
            return stored != null ? stored
                    : Checkpoint.newBuilder().setConnectionId(connectionId).build();
        } finally {
            lock.unlock();
        }
    }

    /** Records an ack or a failure for good of one delivery. */
    Asset recordDelivery(EntityRef ref, String bindingId, long rowVersion, Optional<DeliveryAck> ack,
            String errorMessage) {
        String id = AssetIds.of(ref);
        if (bindingId.isEmpty()) {
            throw LedgerErrors.invalid("binding_id is required");
        }
        if (rowVersion <= 0) {
            throw LedgerErrors.invalid("row_version is required");
        }
        lock.lock();
        try {
            Asset row = rows.get(id);
            if (row == null) {
                throw LedgerErrors.notFound(id);
            }
            if (rowVersion > row.getRowVersion()) {
                throw LedgerErrors.invalid("row_version is ahead of the row");
            }
            SinkDelivery.Builder entry = SinkDelivery.newBuilder().setBindingId(bindingId);
            List<SinkDelivery> others = new ArrayList<>();
            for (SinkDelivery delivery : row.getDeliveriesList()) {
                if (delivery.getBindingId().equals(bindingId)) {
                    entry = delivery.toBuilder();
                } else {
                    others.add(delivery);
                }
            }
            if (rowVersion < Math.max(entry.getDeliveredRowVersion(), entry.getFailedRowVersion())) {
                return row;
            }
            if (ack.isPresent()) {
                entry.setDeliveredRowVersion(rowVersion)
                        .setRevisionId(revisionAt(row, rowVersion))
                        .setFailedRowVersion(0)
                        .clearErrorMessage();
                if (ack.get().hasAccession()) {
                    entry.setAccession(ack.get().getAccession());
                }
            } else {
                entry.setFailedRowVersion(rowVersion).setErrorMessage(errorMessage);
            }
            others.add(entry.setUpdatedAt(now()).build());
            others.sort((a, b) -> a.getBindingId().compareTo(b.getBindingId()));
            Asset next = settle(row.toBuilder().clearDeliveries().addAllDeliveries(others));
            rows.put(id, next);
            publish(next);
            return next;
        } finally {
            lock.unlock();
        }
    }

    /** Records a completed hook run when the row still is where the run started. */
    HookRecorded recordHookRun(EntityRef ref, HookRun run, long deletedPosition) {
        String id = AssetIds.of(ref);
        if (run.getHookId().isEmpty()) {
            throw LedgerErrors.invalid("hook_run.hook_id is required");
        }
        if (run.getRevisionId().isEmpty()) {
            throw LedgerErrors.invalid("hook_run.revision_id is required");
        }
        lock.lock();
        try {
            Asset row = rows.get(id);
            if (row == null) {
                throw LedgerErrors.notFound(id);
            }
            if (row.getStatus() == AssetStatus.ASSET_STATUS_DELETED
                    || !row.getRevisionId().equals(run.getRevisionId())
                    || row.getDeletedPosition() != deletedPosition) {
                return new HookRecorded(row, false);
            }
            List<HookRun> runs = new ArrayList<>();
            for (HookRun existing : row.getHookRunsList()) {
                if (!existing.getHookId().equals(run.getHookId())) {
                    runs.add(existing);
                }
            }
            runs.add(run.hasCompletedAt() ? run : run.toBuilder().setCompletedAt(now()).build());
            runs.sort((a, b) -> a.getHookId().compareTo(b.getHookId()));
            Asset next = row.toBuilder().clearHookRuns().addAllHookRuns(runs).build();
            rows.put(id, next);
            publish(next);
            return new HookRecorded(next, true);
        } finally {
            lock.unlock();
        }
    }

    /** Lists the rows a request selects, a page at a time, in asset_id order. */
    Page list(ListAssetsRequest request) {
        int limit = request.getPageSize() > 0 ? request.getPageSize() : DEFAULT_PAGE_SIZE;
        Set<String> kinds = Set.copyOf(request.getKindsList());
        String accessControl = request.hasAccessControl() ? AssetIds.of(request.getAccessControl()) : "";
        lock.lock();
        try {
            List<Asset> page = new ArrayList<>();
            String next = "";
            for (Asset row : rows.tailMap(request.getPageToken(), false).values()) {
                if (!matches(row, request, kinds, accessControl)) {
                    continue;
                }
                if (page.size() == limit) {
                    next = page.get(page.size() - 1).getAssetId();
                    break;
                }
                page.add(row);
            }
            return new Page(page, next);
        } finally {
            lock.unlock();
        }
    }

    /** Lists what was recorded for one entity, newest first. */
    Page revisions(EntityRef ref, int pageSize, String pageToken) {
        String id = AssetIds.of(ref);
        int limit = pageSize > 0 ? pageSize : DEFAULT_PAGE_SIZE;
        int offset = 0;
        if (!pageToken.isEmpty()) {
            try {
                offset = Integer.parseInt(pageToken);
            } catch (NumberFormatException e) {
                throw LedgerErrors.invalid("page_token is not one this ledger returned");
            }
            if (offset < 0) {
                throw LedgerErrors.invalid("page_token is not one this ledger returned");
            }
        }
        lock.lock();
        try {
            List<Asset> recorded = history.getOrDefault(id, List.of());
            List<Asset> page = new ArrayList<>();
            for (int i = recorded.size() - 1 - offset; i >= 0 && page.size() < limit; i--) {
                page.add(recorded.get(i));
            }
            int end = offset + page.size();
            return new Page(page, end < recorded.size() ? Integer.toString(end) : "");
        } finally {
            lock.unlock();
        }
    }

    /**
     * Registers a callback for every row mutation from now on. The rows that
     * hold a revision are returned with the handle when a snapshot is asked for.
     */
    Watching watch(Consumer<Asset> watcher, boolean snapshot) {
        lock.lock();
        try {
            List<Asset> current = new ArrayList<>();
            if (snapshot) {
                for (Asset row : rows.values()) {
                    if (!row.getRevisionId().isEmpty()) {
                        current.add(row);
                    }
                }
            }
            watchers.add(watcher);
            return new Watching(current, () -> watchers.remove(watcher));
        } finally {
            lock.unlock();
        }
    }

    // ---- rules -------------------------------------------------------------

    private record AccessApplied(Asset asset, boolean changed) {
    }

    private Recorded stored(Asset asset, boolean written, boolean accessWritten) {
        rows.put(asset.getAssetId(), asset);
        remember(asset.getAssetId(), asset);
        publish(asset);
        return new Recorded(asset, written, accessWritten, false, false);
    }

    /** The caller's part of a recorded envelope: every field the ledger owns is cleared. */
    private static Asset observed(Asset request, String id) {
        return request.toBuilder()
                .setAssetId(id)
                .clearPhase()
                .clearStatus()
                .clearLastSeenAt()
                .clearDeletedAt()
                .clearErrorMessage()
                .clearAccessFingerprint()
                .clearAccessRunId()
                .clearAccessRevisionId()
                .clearRowVersion()
                .clearSeenPosition()
                .clearAccessPosition()
                .clearChangePosition()
                .clearDeletedPosition()
                .clearDeliveries()
                .clearHookRuns()
                .build();
    }

    private void remember(String id, Asset recorded) {
        history.computeIfAbsent(id, key -> new ArrayList<>()).add(recorded);
    }

    /** Hands a row to the watchers; a row that never held a revision is not streamed. */
    private void publish(Asset row) {
        if (row.getRevisionId().isEmpty()) {
            return;
        }
        for (Consumer<Asset> watcher : watchers) {
            watcher.accept(row);
        }
    }

    private static Asset seen(Asset row, String runId, long at, Timestamp now) {
        Asset.Builder next = row.toBuilder().setSeenPosition(at).setLastSeenAt(now);
        if (!runId.isEmpty()) {
            next.setRunId(runId);
        }
        return next.build();
    }

    private boolean staleSource(SourceGuard guard) {
        Asset source = rows.get(AssetIds.of(guard.getSource()));
        return source == null
                || source.getStatus() == AssetStatus.ASSET_STATUS_DELETED
                || source.getDeletedPosition() != guard.getDeletedPosition()
                || !source.getRevisionId().equals(guard.getRevisionId());
    }

    private static boolean isLate(Asset incoming, Asset row) {
        return incoming.hasObservedAt() && row.hasObservedAt()
                && compare(incoming.getObservedAt(), row.getObservedAt()) < 0;
    }

    private static boolean later(Timestamp observedAt, Asset row) {
        return !row.hasObservedAt() || compare(observedAt, row.getObservedAt()) > 0;
    }

    /**
     * Builds the row a write stores: the caller's fields from {@code incoming},
     * the ledger's own from {@code row}. Access is applied separately.
     */
    private static Asset fresh(Asset row, Asset incoming, String id, long at, Timestamp now) {
        Asset.Builder next = incoming.toBuilder()
                .setAssetId(id)
                .setStatus(AssetStatus.ASSET_STATUS_PENDING)
                .setRowVersion(at)
                .setChangePosition(at)
                .setSeenPosition(at)
                .setLastSeenAt(now)
                .clearAccess();
        boolean known = row != null && !row.getRevisionId().isEmpty();
        next.setPhase(known ? AssetPhase.ASSET_PHASE_UPDATE : AssetPhase.ASSET_PHASE_INITIAL);
        if (!known && !incoming.hasFirstSeenAt()) {
            next.setFirstSeenAt(now);
        }
        if (row == null) {
            return next.build();
        }
        boolean revived = row.getStatus() == AssetStatus.ASSET_STATUS_DELETED;
        next.setDeletedPosition(row.getDeletedPosition())
                .addAllDeliveries(row.getDeliveriesList());
        if (known) {
            next.setFirstSeenAt(row.getFirstSeenAt());
        }
        if (!revived) {
            next.addAllHookRuns(row.getHookRunsList());
        }
        if (incoming.getPreviousRevisionId().isEmpty() && known) {
            next.setPreviousRevisionId(row.getRevisionId().equals(incoming.getRevisionId())
                    ? row.getPreviousRevisionId() : row.getRevisionId());
        }
        if (incoming.getRunId().isEmpty()) {
            next.setRunId(row.getRunId());
        }
        if (incoming.getCursor().isEmpty()) {
            next.setCursor(row.getCursor());
        }
        if (!incoming.hasObservedAt() && row.hasObservedAt()) {
            next.setObservedAt(row.getObservedAt());
        }
        if (!incoming.hasLastWrite() && row.hasLastWrite()) {
            next.setLastWrite(row.getLastWrite()).setLastWriteBindingId(row.getLastWriteBindingId());
        }
        if (!incoming.hasSourceOfRecord() && row.hasSourceOfRecord()) {
            next.setSourceOfRecord(row.getSourceOfRecord().toBuilder().setMarkerMissing(true));
        }
        if (row.hasAccess()) {
            next.setAccess(row.getAccess())
                    .setAccessFingerprint(row.getAccessFingerprint())
                    .setAccessRunId(row.getAccessRunId())
                    .setAccessRevisionId(row.getAccessRevisionId())
                    .setAccessPosition(row.getAccessPosition());
        }
        return next.build();
    }

    /** Stores the access {@code incoming} carries when it differs from the row's. */
    private static AccessApplied withAccess(Asset row, Asset incoming, long at) {
        if (!incoming.hasAccess()) {
            return new AccessApplied(row, false);
        }
        String fingerprint = fingerprint(incoming.getAccess());
        Asset.Builder next = row.toBuilder().setAccessRevisionId(row.getRevisionId());
        if (fingerprint.equals(row.getAccessFingerprint())) {
            return new AccessApplied(next.build(), false);
        }
        boolean revisionWritten = row.getRowVersion() == at;
        next.setAccess(incoming.getAccess())
                .setAccessFingerprint(fingerprint)
                .setAccessRunId(incoming.getRunId())
                .setAccessPosition(at)
                .setRowVersion(at)
                .setChangePosition(at);
        return new AccessApplied(settle(next), !revisionWritten);
    }

    /** Whether an entity the row's access names changed after the access was last set. */
    private boolean stale(Asset row, String onlyControl) {
        for (String control : controls(row.getAccess(), new HashSet<>())) {
            if (!onlyControl.isEmpty() && !onlyControl.equals(control)) {
                continue;
            }
            Asset guard = rows.get(control);
            if (guard != null && guard.getChangePosition() > row.getAccessPosition()) {
                return true;
            }
        }
        return false;
    }

    private static Set<String> controls(EntityAccess access, Set<String> into) {
        for (EntityRef control : access.getControlsList()) {
            into.add(AssetIds.of(control));
        }
        for (EntityAccess ancestor : access.getAllOfList()) {
            controls(ancestor, into);
        }
        return into;
    }

    /** Marks {@code row} deleted, then the rows derived from it and recorded under it. */
    private void cascade(Asset row, boolean cascaded, String runId, String cursor,
            Optional<Timestamp> observedAt, Timestamp now, List<Deleted> marked) {
        long at = ++position;
        Asset.Builder next = row.toBuilder()
                .setPhase(AssetPhase.ASSET_PHASE_DELETE)
                .setStatus(AssetStatus.ASSET_STATUS_DELETED)
                .setDeletedAt(now)
                .setRowVersion(at)
                .setChangePosition(at)
                .setDeletedPosition(at)
                .clearHookRuns()
                .clearErrorMessage();
        if (!runId.isEmpty()) {
            next.setRunId(runId);
        }
        if (!cursor.isEmpty()) {
            next.setCursor(cursor);
        }
        if (observedAt.isPresent() && later(observedAt.get(), row)) {
            next.setObservedAt(observedAt.get());
        }
        Asset deleted = next.build();
        rows.put(deleted.getAssetId(), deleted);
        remember(deleted.getAssetId(), deleted);
        publish(deleted);
        marked.add(new Deleted(deleted, cascaded));
        dropCursor(deleted);
        for (Asset candidate : List.copyOf(rows.values())) {
            Asset other = rows.get(candidate.getAssetId());
            if (other.getStatus() != AssetStatus.ASSET_STATUS_DELETED && dependsOn(other, deleted)) {
                cascade(other, true, runId, "", observedAt, now, marked);
            }
        }
    }

    private static boolean dependsOn(Asset row, Asset parent) {
        if (row.hasScope() && row.getScope().equals(parent.getRef())) {
            return true;
        }
        for (EntityRevision source : row.getLineage().getDerivedFromList()) {
            if (source.getRef().equals(parent.getRef())) {
                return true;
            }
        }
        return false;
    }

    private void dropCursor(Asset scope) {
        Checkpoint stored = checkpoints.get(scope.getRef().getConnectionId());
        if (stored == null) {
            return;
        }
        List<ScopeCursor> kept = new ArrayList<>();
        for (ScopeCursor cursor : stored.getCursorsList()) {
            if (!scopeKey(cursor).equals(scope.getAssetId())) {
                kept.add(cursor);
            }
        }
        if (kept.size() != stored.getCursorsCount()) {
            checkpoints.put(stored.getConnectionId(),
                    stored.toBuilder().clearCursors().addAllCursors(kept).setUpdatedAt(now()).build());
        }
    }

    private static String scopeKey(ScopeCursor cursor) {
        return cursor.hasScope() ? AssetIds.of(cursor.getScope()) : "";
    }

    /** The revision the row held at {@code rowVersion}; empty when no longer known. */
    private String revisionAt(Asset row, long rowVersion) {
        if (row.getRowVersion() == rowVersion) {
            return row.getRevisionId();
        }
        List<Asset> recorded = history.getOrDefault(row.getAssetId(), List.of());
        String revision = "";
        for (Asset entry : recorded) {
            if (entry.getRowVersion() > 0 && entry.getRowVersion() <= rowVersion) {
                revision = entry.getRevisionId();
            }
        }
        return revision;
    }

    /**
     * Sets status and error_message from the delivery entries the row holds.
     * A deleted row stays DELETED.
     */
    private static Asset settle(Asset.Builder row) {
        if (row.getStatus() == AssetStatus.ASSET_STATUS_DELETED) {
            return row.build();
        }
        AssetStatus status = row.getDeliveriesCount() == 0
                ? AssetStatus.ASSET_STATUS_PENDING : AssetStatus.ASSET_STATUS_SYNCED;
        SinkDelivery failed = null;
        for (SinkDelivery delivery : row.getDeliveriesList()) {
            long settled = Math.max(delivery.getDeliveredRowVersion(), delivery.getFailedRowVersion());
            if (settled < row.getChangePosition()) {
                status = AssetStatus.ASSET_STATUS_PENDING;
            }
            if (delivery.getFailedRowVersion() > delivery.getDeliveredRowVersion()
                    && (failed == null || delivery.getFailedRowVersion() > failed.getFailedRowVersion())) {
                failed = delivery;
            }
        }
        if (status == AssetStatus.ASSET_STATUS_SYNCED && failed != null) {
            status = AssetStatus.ASSET_STATUS_FAILED;
        }
        row.setStatus(status);
        if (status == AssetStatus.ASSET_STATUS_FAILED) {
            row.setErrorMessage(failed.getErrorMessage());
        } else {
            row.clearErrorMessage();
        }
        return row.build();
    }

    private boolean matches(Asset row, ListAssetsRequest request, Set<String> kinds,
            String accessControl) {
        EntityRef ref = row.getRef();
        if (!request.getConnectorId().isEmpty() && !request.getConnectorId().equals(ref.getConnectorId())) {
            return false;
        }
        if (!request.getConnectionId().isEmpty()
                && !request.getConnectionId().equals(ref.getConnectionId())) {
            return false;
        }
        if (!kinds.isEmpty() && !kinds.contains(ref.getKind())) {
            return false;
        }
        if (request.hasParent() && !row.getParentsList().contains(request.getParent())) {
            return false;
        }
        if (request.getStatus() != AssetStatus.ASSET_STATUS_UNSPECIFIED
                && request.getStatus() != row.getStatus()) {
            return false;
        }
        if (request.getPhase() != AssetPhase.ASSET_PHASE_UNSPECIFIED
                && request.getPhase() != row.getPhase()) {
            return false;
        }
        if (request.hasScope() && !(row.hasScope() && row.getScope().equals(request.getScope()))) {
            return false;
        }
        if (!accessControl.isEmpty()
                && !controls(row.getAccess(), new HashSet<>()).contains(accessControl)) {
            return false;
        }
        return !request.hasUndelivered() || due(row, request.getUndelivered());
    }

    /** Whether a binding has still to receive the row. */
    private static boolean due(Asset row, UndeliveredFilter filter) {
        long delivered = 0;
        long failed = 0;
        for (SinkDelivery delivery : row.getDeliveriesList()) {
            if (delivery.getBindingId().equals(filter.getBindingId())) {
                delivered = delivery.getDeliveredRowVersion();
                failed = delivery.getFailedRowVersion();
            }
        }
        if (row.getStatus() == AssetStatus.ASSET_STATUS_DELETED && delivered == 0) {
            return false;
        }
        long at = filter.getResolveAccess() ? row.getRowVersion() : row.getChangePosition();
        return at > filter.getAfterPosition() && at > delivered && at > failed;
    }

    private static String fingerprint(EntityAccess access) {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            CodedOutputStream out = CodedOutputStream.newInstance(bytes);
            out.useDeterministicSerialization();
            access.writeTo(out);
            out.flush();
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required of every Java runtime", e);
        }
    }

    private static int compare(Timestamp a, Timestamp b) {
        int seconds = Long.compare(a.getSeconds(), b.getSeconds());
        return seconds != 0 ? seconds : Integer.compare(a.getNanos(), b.getNanos());
    }

    private Timestamp now() {
        Instant instant = clock.instant();
        return Timestamp.newBuilder().setSeconds(instant.getEpochSecond()).setNanos(instant.getNano()).build();
    }
}
