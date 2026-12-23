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
import ai.pipestream.integration.v1.WriteReceipt;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.Timestamp;
import io.grpc.StatusRuntimeException;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.SQLException;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * The ledger: rows, their history, checkpoints and the one sequence of
 * positions, with the rules of {@code LedgerWriteService}. Every call is
 * atomic. What it holds lives in a {@link LedgerStore}.
 */
public final class Ledger implements AutoCloseable {

    /** Rows a page holds when the request names no size. */
    private static final int DEFAULT_PAGE_SIZE = 500;

    private final InstantSource clock;
    private final LedgerStore store;
    private final ReentrantLock lock = new ReentrantLock();
    private final CopyOnWriteArrayList<Consumer<Asset>> watchers = new CopyOnWriteArrayList<>();
    private final List<Asset> unpublished = new ArrayList<>();
    private StatusRuntimeException refusal;

    /** Creates an empty in-memory ledger on the system clock. Nothing survives the process. */
    public Ledger() {
        this(InstantSource.system());
    }

    /**
     * Creates an empty in-memory ledger. Nothing survives the process.
     *
     * @param clock source of the timestamps the ledger fills
     */
    public Ledger(InstantSource clock) {
        this(new MemoryLedgerStore(), clock);
    }

    /**
     * Opens a ledger kept in a SQLite database, creating its tables when
     * the database is new. What was recorded before is there again.
     *
     * @param jdbcUrl {@code jdbc:sqlite:<file>}
     * @return the ledger, on the system clock
     * @throws SQLException when the database cannot be opened
     */
    public static Ledger open(String jdbcUrl) throws SQLException {
        return open(jdbcUrl, InstantSource.system());
    }

    static Ledger open(String jdbcUrl, InstantSource clock) throws SQLException {
        return new Ledger(SqliteLedgerStore.open(jdbcUrl), clock);
    }

    Ledger(LedgerStore store, InstantSource clock) {
        this.store = Objects.requireNonNull(store, "store");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /** Releases the store. */
    @Override
    public void close() {
        lock.lock();
        try {
            store.close();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Runs one write call: its changes are stored together or not at all,
     * and watchers hear of them only once they are stored.
     */
    private <T> T write(Supplier<T> work) {
        lock.lock();
        try {
            unpublished.clear();
            refusal = null;
            T result = store.atomic(work);
            for (Asset row : unpublished) {
                for (Consumer<Asset> watcher : watchers) {
                    watcher.accept(row);
                }
            }
            if (refusal != null) {
                throw refusal;
            }
            return result;
        } finally {
            unpublished.clear();
            refusal = null;
            lock.unlock();
        }
    }

    private <T> T read(Supplier<T> work) {
        lock.lock();
        try {
            return store.atomic(work);
        } finally {
            lock.unlock();
        }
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

    /** A row after a hook run was offered. */
    record HookRecorded(Asset asset, boolean recorded) {
    }

    /** Takes a new position. */
    long takePosition() {
        return write(store::nextPosition);
    }

    /** Looks up one row. */
    Optional<Asset> get(EntityRef ref) {
        String id = AssetIds.of(ref);
        return read(() -> Optional.ofNullable(store.row(id)));
    }

    /** Records one observation under the RecordAsset rules. */
    Recorded record(Asset request, Optional<SourceGuard> guard) {
        String id = AssetIds.of(request.getRef());
        if (request.getRevisionId().isEmpty()) {
            throw LedgerErrors.invalid("asset.revision_id is required");
        }
        Asset incoming = observed(request, id);
        if (incoming.hasScope()) {
            AssetIds.of(incoming.getScope());
        }
        incoming.getLineage().getDerivedFromList().forEach(source -> AssetIds.of(source.getRef()));
        LedgerStore.controls(incoming.getAccess());
        return write(() -> {
            long at = store.nextPosition();
            Timestamp now = now();
            Asset row = store.row(id);
            if (row != null) {
                row = seen(row, incoming.getRunId(), at, now);
                store.put(row);
            }
            if (guard.isPresent() && staleSource(guard.get())) {
                store.remember(incoming);
                if (row != null) {
                    publish(row);
                }
                return new Recorded(row == null ? incoming : row, false, false, false, true);
            }
            if (row == null) {
                Asset created = withAccess(fresh(null, incoming, id, at, now), incoming, at).asset();
                return stored(created);
            }
            boolean deleted = row.getStatus() == AssetStatus.ASSET_STATUS_DELETED;
            if (!deleted && !row.getRevisionId().isEmpty() && otherSources(row, incoming)) {
                publish(row);
                refusal = LedgerErrors.lineageConflict(id, row.getLineage().getDerivedFromList());
                return null;
            }
            if (isLate(incoming, row)) {
                store.remember(incoming);
                publish(row);
                return new Recorded(row, false, false, true, false);
            }
            boolean sameRevision = !deleted && row.getRevisionId().equals(incoming.getRevisionId());
            if (deleted || !sameRevision || (row.getPartial() && !incoming.getPartial())) {
                Asset written = withAccess(fresh(row, incoming, id, at, now), incoming, at).asset();
                return stored(written);
            }
            if (!incoming.getPartial() && !row.getFingerprint().equals(incoming.getFingerprint())) {
                publish(row);
                refusal = LedgerErrors.revisionConflict(id, incoming.getRevisionId());
                return null;
            }
            // A replay, or a partial envelope of the current revision.
            Asset.Builder replayed = row.toBuilder();
            if (incoming.hasObservedAt() && later(incoming.getObservedAt(), row)) {
                replayed.setObservedAt(incoming.getObservedAt());
            }
            boolean replay = incoming.getPartial() == row.getPartial()
                    && incoming.getFingerprint().equals(row.getFingerprint());
            if (!replay) {
                store.remember(incoming);
            }
            AccessApplied applied = withAccess(replayed.build(), incoming, at);
            store.put(applied.asset());
            publish(applied.asset());
            return new Recorded(applied.asset(), false, applied.changed(), false, false);
        });
    }

    /** Marks a live row as seen by a run. */
    boolean markSeen(EntityRef ref, String runId) {
        String id = AssetIds.of(ref);
        return write(() -> {
            Asset row = store.row(id);
            if (row == null || row.getStatus() == AssetStatus.ASSET_STATUS_DELETED) {
                return false;
            }
            Asset marked = seen(row, runId, store.nextPosition(), now());
            store.put(marked);
            publish(marked);
            return true;
        });
    }

    /** Refreshes the stale rows one control guards, or all of a connection. */
    Refreshed refreshAccess(Optional<EntityRef> control, String connectionId, int pageSize) {
        String controlId = control.map(AssetIds::of).orElse("");
        if (control.isEmpty() && connectionId.isEmpty()) {
            throw LedgerErrors.invalid("connection_id is required when control is unset");
        }
        int limit = pageSize > 0 ? pageSize : DEFAULT_PAGE_SIZE;
        return write(() -> {
            List<Asset> stale = store.stale(controlId, control.isPresent() ? "" : connectionId,
                    limit + 1);
            List<Asset> refreshed = new ArrayList<>();
            for (Asset row : stale.subList(0, Math.min(limit, stale.size()))) {
                long at = store.nextPosition();
                Asset next = row.toBuilder().setRowVersion(at).setAccessPosition(at).build();
                store.put(next);
                publish(next);
                refreshed.add(next);
            }
            return new Refreshed(refreshed, stale.size() > limit);
        });
    }

    /** Marks one row deleted, with the cascades. */
    List<Deleted> delete(EntityRef ref, String runId, String cursor, Optional<Timestamp> observedAt) {
        String id = AssetIds.of(ref);
        return write(() -> {
            Asset row = store.row(id);
            Timestamp now = now();
            if (row == null) {
                if (observedAt.isPresent()) {
                    long at = store.nextPosition();
                    store.put(Asset.newBuilder()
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
                return List.<Deleted>of();
            }
            if (row.getStatus() == AssetStatus.ASSET_STATUS_DELETED) {
                if (observedAt.isPresent() && later(observedAt.get(), row)) {
                    store.put(row.toBuilder().setObservedAt(observedAt.get()).build());
                }
                return List.<Deleted>of();
            }
            if (observedAt.isPresent() && row.hasObservedAt()
                    && compare(observedAt.get(), row.getObservedAt()) < 0) {
                return List.<Deleted>of();
            }
            List<Deleted> marked = new ArrayList<>();
            cascade(row, false, runId, cursor, observedAt, now, marked);
            return marked;
        });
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
        scope.ifPresent(AssetIds::of);
        return write(() -> {
            Timestamp now = now();
            List<Deleted> marked = new ArrayList<>();
            for (Asset candidate : store.unseen(connectionId, wanted, scope, beginPosition)) {
                Asset row = store.row(candidate.getAssetId());
                if (row.getStatus() != AssetStatus.ASSET_STATUS_DELETED && !receiptOnly(row)
                        && row.getSeenPosition() < beginPosition) {
                    cascade(row, false, runId, "", observedAt, now, marked);
                }
            }
            return marked;
        });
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
        incoming.getCursorsList().forEach(Ledger::scopeKey);
        return write(() -> {
            Checkpoint stored = store.checkpoint(incoming.getConnectionId());
            TreeMap<String, ScopeCursor> cursors = new TreeMap<>(AssetIds.ORDER);
            if (stored != null) {
                stored.getCursorsList().forEach(cursor -> cursors.put(scopeKey(cursor), cursor));
            }
            List<EntityRef> skipped = new ArrayList<>();
            for (ScopeCursor cursor : incoming.getCursorsList()) {
                String key = scopeKey(cursor);
                Asset scopeRow = key.isEmpty() ? null : store.row(key);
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
            store.putCheckpoint(merged);
            return new Merged(merged, skipped);
        });
    }

    /** Reads the checkpoint of a connection; empty cursors when none is stored. */
    Checkpoint checkpoint(String connectionId) {
        return read(() -> {
            Checkpoint stored = store.checkpoint(connectionId);
            return stored != null ? stored
                    : Checkpoint.newBuilder().setConnectionId(connectionId).build();
        });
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
        return write(() -> {
            Asset row = store.row(id);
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
                        .setRevisionId(row.getRowVersion() == rowVersion
                                ? row.getRevisionId() : store.revisionAt(id, rowVersion))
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
            store.put(next);
            publish(next);
            return next;
        });
    }

    /** Stores the receipt of an accepted write on its entity's row, making a row that holds it alone when there is none. */
    Asset recordWriteReceipt(WriteReceipt receipt, String bindingId) {
        if (!receipt.hasEntity()) {
            throw LedgerErrors.invalid("receipt.entity is required");
        }
        String id = AssetIds.of(receipt.getEntity());
        if (receipt.getRevisionId().isEmpty()) {
            throw LedgerErrors.invalid("receipt.revision_id is required");
        }
        return write(() -> {
            Asset row = store.row(id);
            Asset.Builder next = row != null ? row.toBuilder()
                    : Asset.newBuilder().setAssetId(id).setRef(receipt.getEntity());
            Asset stored = next.setLastWrite(receipt).setLastWriteBindingId(bindingId).build();
            store.put(stored);
            return stored;
        });
    }

    /** True for a row that holds a write receipt and has never held a revision. */
    private static boolean receiptOnly(Asset row) {
        return row.getRevisionId().isEmpty() && row.getStatus() != AssetStatus.ASSET_STATUS_DELETED;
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
        return write(() -> {
            Asset row = store.row(id);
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
            store.put(next);
            publish(next);
            return new HookRecorded(next, true);
        });
    }

    /** Lists the rows a request selects, a page at a time, in asset_id order. */
    Page list(ListAssetsRequest request) {
        int limit = request.getPageSize() > 0 ? request.getPageSize() : DEFAULT_PAGE_SIZE;
        Set<String> kinds = Set.copyOf(request.getKindsList());
        String accessControl = request.hasAccessControl() ? AssetIds.of(request.getAccessControl()) : "";
        if (request.hasDerivedFrom()) {
            AssetIds.of(request.getDerivedFrom());
        }
        return read(() -> {
            List<Asset> page = new ArrayList<>();
            String after = request.getPageToken();
            while (true) {
                List<Asset> batch = store.after(after, request, limit + 1);
                for (Asset row : batch) {
                    after = row.getAssetId();
                    if (receiptOnly(row) || !matches(row, request, kinds, accessControl)) {
                        continue;
                    }
                    if (page.size() == limit) {
                        return new Page(page, page.get(page.size() - 1).getAssetId());
                    }
                    page.add(row);
                }
                if (batch.size() <= limit) {
                    return new Page(page, "");
                }
            }
        });
    }

    /**
     * Lists the rows of a connection a binding has still to receive, in
     * row_version order. One call examines at most a page of the rows
     * written after the binding's delivery mark, and moves the mark over
     * the rows it finds not due before the first due one.
     */
    Page undelivered(String connectionId, String bindingId, List<String> kindList, long afterPosition,
            boolean resolveAccess, int pageSize, String pageToken) {
        if (connectionId.isEmpty()) {
            throw LedgerErrors.invalid("connection_id is required");
        }
        if (bindingId.isEmpty()) {
            throw LedgerErrors.invalid("binding_id is required");
        }
        if (afterPosition < 0) {
            throw LedgerErrors.invalid("after_position is negative");
        }
        long token;
        try {
            token = pageToken.isEmpty() ? 0 : Long.parseLong(pageToken);
        } catch (NumberFormatException e) {
            throw LedgerErrors.invalid("page_token is not one this ledger returned");
        }
        if (token < 0) {
            throw LedgerErrors.invalid("page_token is not one this ledger returned");
        }
        int limit = pageSize > 0 ? pageSize : DEFAULT_PAGE_SIZE;
        Set<String> kinds = Set.copyOf(kindList);
        String filter = deliveryFilter(kinds, afterPosition, resolveAccess);
        return read(() -> {
            LedgerStore.DeliveryMark mark = store.deliveryMark(bindingId, connectionId);
            long settled = mark != null && mark.filter().equals(filter) ? mark.position() : afterPosition;
            long from = Math.max(token, settled);
            boolean settling = from == settled;
            long reached = from;
            List<Asset> due = new ArrayList<>();
            List<LedgerStore.Versioned> examined = store.versions(connectionId, from, kinds, limit);
            for (LedgerStore.Versioned entry : examined) {
                Asset row = entry.row();
                if (row != null && !receiptOnly(row) && due(row, bindingId, afterPosition, resolveAccess)) {
                    due.add(row);
                    settling = false;
                } else if (settling) {
                    settled = entry.rowVersion();
                }
                reached = entry.rowVersion();
            }
            if (mark == null || !mark.filter().equals(filter) || mark.position() != settled) {
                store.putDeliveryMark(bindingId, connectionId, new LedgerStore.DeliveryMark(filter, settled));
            }
            return new Page(due, examined.size() < limit ? "" : Long.toString(reached));
        });
    }

    /** Lists what was recorded for one entity, newest first. */
    Page revisions(EntityRef ref, int pageSize, String pageToken) {
        String id = AssetIds.of(ref);
        int limit = pageSize > 0 ? pageSize : DEFAULT_PAGE_SIZE;
        int offset;
        try {
            offset = pageToken.isEmpty() ? 0 : Integer.parseInt(pageToken);
        } catch (NumberFormatException e) {
            throw LedgerErrors.invalid("page_token is not one this ledger returned");
        }
        if (offset < 0) {
            throw LedgerErrors.invalid("page_token is not one this ledger returned");
        }
        return read(() -> {
            List<Asset> page = store.history(id, offset, limit);
            int end = offset + page.size();
            return new Page(page, end < store.historySize(id) ? Integer.toString(end) : "");
        });
    }

    /**
     * Registers a callback for every row mutation from now on.
     *
     * @return the way to end it
     */
    Runnable watch(Consumer<Asset> watcher) {
        return read(() -> {
            watchers.add(watcher);
            return () -> watchers.remove(watcher);
        });
    }

    /** A part of a snapshot: its rows that hold a revision, and where the next part starts. */
    record SnapshotPage(List<Asset> rows, String reached, boolean last) {
    }

    /**
     * Reads the next rows of a snapshot in asset_id order and hands them to
     * {@code taker} before any later mutation reaches a watcher.
     */
    void snapshot(String after, ListAssetsRequest filter, int limit, Consumer<SnapshotPage> taker) {
        Set<String> kinds = Set.copyOf(filter.getKindsList());
        read(() -> {
            List<Asset> batch = store.after(after, filter, limit);
            List<Asset> rows = new ArrayList<>();
            for (Asset row : batch) {
                if (!row.getRevisionId().isEmpty() && matches(row, filter, kinds, "")) {
                    rows.add(row);
                }
            }
            taker.accept(new SnapshotPage(rows,
                    batch.isEmpty() ? after : batch.get(batch.size() - 1).getAssetId(),
                    batch.size() < limit));
            return null;
        });
    }

    // ---- rules -------------------------------------------------------------

    private record AccessApplied(Asset asset, boolean changed) {
    }

    private Recorded stored(Asset asset) {
        store.put(asset);
        store.remember(asset);
        publish(asset);
        return new Recorded(asset, true, false, false, false);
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
                .clearLastWrite()
                .clearLastWriteBindingId()
                .clearSelfWrite()
                .build();
    }

    /** Queues a row for the watchers; a row that never held a revision is not streamed. */
    private void publish(Asset row) {
        if (!row.getRevisionId().isEmpty()) {
            unpublished.add(row);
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
        Asset source = store.row(AssetIds.of(guard.getSource()));
        return source == null
                || source.getStatus() == AssetStatus.ASSET_STATUS_DELETED
                || source.getDeletedPosition() != guard.getDeletedPosition()
                || !source.getRevisionId().equals(guard.getRevisionId());
    }

    /**
     * True when an observation is derived from other entities than the row:
     * neither is derived from an entity the other is derived from, and at
     * least one is derived.
     */
    private static boolean otherSources(Asset row, Asset incoming) {
        List<EntityRevision> held = row.getLineage().getDerivedFromList();
        List<EntityRevision> offered = incoming.getLineage().getDerivedFromList();
        if (held.isEmpty() && offered.isEmpty()) {
            return false;
        }
        return held.stream().noneMatch(source -> offered.stream()
                .anyMatch(other -> sameEntity(source.getRef(), other.getRef())));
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
        if (row.hasLastWrite()) {
            next.setLastWrite(row.getLastWrite()).setLastWriteBindingId(row.getLastWriteBindingId())
                    .setSelfWrite(row.getLastWrite().getRevisionId().equals(incoming.getRevisionId()));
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

    /** Marks {@code row} deleted, then the rows derived from it and recorded under it. */
    private void cascade(Asset row, boolean cascaded, String runId, String cursor,
            Optional<Timestamp> observedAt, Timestamp now, List<Deleted> marked) {
        long at = store.nextPosition();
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
        store.put(deleted);
        store.remember(deleted);
        publish(deleted);
        marked.add(new Deleted(deleted, cascaded));
        dropCursor(deleted);
        for (Asset candidate : store.dependents(deleted.getRef())) {
            Asset other = store.row(candidate.getAssetId());
            if (other.getStatus() != AssetStatus.ASSET_STATUS_DELETED) {
                cascade(other, true, runId, "", observedAt, now, marked);
            }
        }
    }

    private void dropCursor(Asset scope) {
        Checkpoint stored = store.checkpoint(scope.getRef().getConnectionId());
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
            store.putCheckpoint(
                    stored.toBuilder().clearCursors().addAllCursors(kept).setUpdatedAt(now()).build());
        }
    }

    private static String scopeKey(ScopeCursor cursor) {
        return cursor.hasScope() ? AssetIds.of(cursor.getScope()) : "";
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

    private static boolean matches(Asset row, ListAssetsRequest request, Set<String> kinds,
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
                && !LedgerStore.controls(row.getAccess()).contains(accessControl)) {
            return false;
        }
        if (request.hasDerivedFrom() && row.getLineage().getDerivedFromList().stream()
                .noneMatch(source -> sameEntity(source.getRef(), request.getDerivedFrom()))) {
            return false;
        }
        if (!request.getProducerId().isEmpty() && !request.getProducerId().equals(row.getLineage().getProducerId())) {
            return false;
        }
        return true;
    }

    /** Whether two refs name the same entity (the same asset_id). */
    private static boolean sameEntity(EntityRef first, EntityRef second) {
        return first.getConnectorId().equals(second.getConnectorId())
                && first.getConnectionId().equals(second.getConnectionId())
                && first.getKind().equals(second.getKind()) && first.getNativeId().equals(second.getNativeId());
    }

    /** Whether a binding has still to receive the row. */
    private static boolean due(Asset row, String bindingId, long afterPosition, boolean resolveAccess) {
        long delivered = 0;
        long failed = 0;
        for (SinkDelivery delivery : row.getDeliveriesList()) {
            if (delivery.getBindingId().equals(bindingId)) {
                delivered = delivery.getDeliveredRowVersion();
                failed = delivery.getFailedRowVersion();
            }
        }
        if (row.getStatus() == AssetStatus.ASSET_STATUS_DELETED && delivered == 0) {
            return false;
        }
        long at = resolveAccess ? row.getRowVersion() : row.getChangePosition();
        return at > afterPosition && at > delivered && at > failed;
    }

    /** Names what a binding selects, so a delivery mark is used only for the selection it was stored under. */
    private static String deliveryFilter(Set<String> kinds, long afterPosition, boolean resolveAccess) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update((afterPosition + (resolveAccess ? " access" : " change")).getBytes(StandardCharsets.UTF_8));
            for (String kind : new TreeSet<>(kinds)) {
                digest.update((byte) 0);
                digest.update(kind.getBytes(StandardCharsets.UTF_8));
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required of every Java runtime", e);
        }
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
