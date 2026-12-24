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
import ai.pipestream.integration.v1.ListHookDueRequest;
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
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * The ledger: rows, their history, checkpoints and the one sequence of
 * positions, with the rules of {@code LedgerWriteService}. What it holds
 * lives in a {@link LedgerStore}, which one call at a time has under a
 * lock. A call that has more rows to read or to change than the batch size
 * does so in several holds of the lock, each stored together or not at all,
 * and calls that wait get the lock in between, in the order they came.
 */
public final class Ledger implements AutoCloseable {

    /** Rows read or changed in one hold of the lock when no batch size is given. */
    public static final int DEFAULT_BATCH_SIZE = 500;

    private final InstantSource clock;
    private final LedgerStore store;
    private final int batchSize;
    private final ReentrantLock lock = new ReentrantLock(true);
    private final CopyOnWriteArrayList<Runnable> watchers = new CopyOnWriteArrayList<>();
    private final Map<Long, Cascading> cascading = new TreeMap<>();
    private final List<Runnable> onceStored = new ArrayList<>();
    private final List<Asset> withoutCursor = new ArrayList<>();
    private boolean rowsWritten;
    private StatusRuntimeException refusal;

    /** Creates an empty in-memory ledger on the system clock. Nothing survives the process. */
    public Ledger() {
        this(DEFAULT_BATCH_SIZE);
    }

    /**
     * Creates an empty in-memory ledger on the system clock. Nothing survives the process.
     *
     * @param batchSize the most rows one hold of the ledger's lock reads or changes
     * @throws IllegalArgumentException when the batch size is less than 1
     */
    public Ledger(int batchSize) {
        this(new MemoryLedgerStore(), InstantSource.system(), batchSize);
    }

    /**
     * Creates an empty in-memory ledger. Nothing survives the process.
     *
     * @param clock source of the timestamps the ledger fills
     */
    public Ledger(InstantSource clock) {
        this(new MemoryLedgerStore(), clock, DEFAULT_BATCH_SIZE);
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
        return open(jdbcUrl, DEFAULT_BATCH_SIZE);
    }

    /**
     * Opens a ledger kept in a SQLite database, creating its tables when
     * the database is new. What was recorded before is there again, and the
     * cascades of deletes that were cut short are finished.
     *
     * @param jdbcUrl {@code jdbc:sqlite:<file>}
     * @param batchSize the most rows one hold of the ledger's lock reads or changes
     * @return the ledger, on the system clock
     * @throws SQLException when the database cannot be opened
     * @throws IllegalArgumentException when the batch size is less than 1
     */
    public static Ledger open(String jdbcUrl, int batchSize) throws SQLException {
        return open(jdbcUrl, InstantSource.system(), batchSize);
    }

    static Ledger open(String jdbcUrl, InstantSource clock, int batchSize) throws SQLException {
        LedgerStore store = SqliteLedgerStore.open(jdbcUrl);
        try {
            return new Ledger(store, clock, batchSize);
        } catch (RuntimeException e) {
            store.close();
            throw e;
        }
    }

    /** Opens the ledger over a store and finishes the cascades it holds. */
    Ledger(LedgerStore store, InstantSource clock, int batchSize) {
        this.store = Objects.requireNonNull(store, "store");
        this.clock = Objects.requireNonNull(clock, "clock");
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be positive");
        }
        this.batchSize = batchSize;
        read(store::cascades).forEach((position, connectionId) ->
                cascading.put(position, new Cascading(position, connectionId, null)));
        for (String connectionId : cascading.values().stream().map(Cascading::connectionId).distinct().toList()) {
            sweep(connectionId, (sweep, left) -> 0, marked -> { });
        }
    }

    /** The most rows one hold of the lock reads or changes. */
    int batchSize() {
        return batchSize;
    }

    /** The rows a page takes in one hold of the lock: the size asked for, at most the batch size. */
    private int inOneHold(int pageSize) {
        return pageSize > 0 ? Math.min(pageSize, batchSize) : batchSize;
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
     * Holds the lock for one write: its changes are stored together or not
     * at all, and watchers are told of the rows written only once they are stored.
     */
    private <T> T write(Supplier<T> work) {
        lock.lock();
        try {
            forget();
            T result = store.atomic(() -> {
                T done = work.get();
                dropCursors();
                return done;
            });
            onceStored.forEach(Runnable::run);
            if (rowsWritten) {
                watchers.forEach(Runnable::run);
            }
            if (refusal != null) {
                throw refusal;
            }
            return result;
        } finally {
            forget();
            lock.unlock();
        }
    }

    /** Clears what one write collects until it is stored. */
    private void forget() {
        rowsWritten = false;
        onceStored.clear();
        withoutCursor.clear();
        refusal = null;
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

    /** One page of a checkpoint's entries. */
    record CheckpointPage(Checkpoint checkpoint, String nextPageToken) {
    }

    /** One page of refreshed rows. */
    record Refreshed(List<Asset> assets, String nextPageToken) {
    }

    /** The entries a merge stored, with the scopes whose entry was left out. */
    record Merged(Checkpoint checkpoint, List<EntityRef> skippedScopes) {
    }

    /** A row after the outcome of a hook was offered. */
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
            Asset row = current(id);
            boolean staleSource = guard.isPresent() && staleSource(guard.get());
            long at = store.nextPosition();
            Timestamp now = now();
            if (row != null) {
                row = seen(row, incoming.getRunId(), at, now);
                store.put(row);
            }
            if (staleSource) {
                store.remember(incoming);
                return new Recorded(row == null ? incoming : row, false, false, false, true);
            }
            if (row == null) {
                Asset created = withAccess(fresh(null, incoming, id, at, now), incoming, at).asset();
                return stored(created);
            }
            boolean deleted = row.getStatus() == AssetStatus.ASSET_STATUS_DELETED;
            if (!deleted && !row.getRevisionId().isEmpty() && otherSources(row, incoming)) {
                refusal = LedgerErrors.lineageConflict(id, row.getLineage().getDerivedFromList());
                return null;
            }
            if (isLate(incoming, row)) {
                store.remember(incoming);
                return new Recorded(row, false, false, true, false);
            }
            boolean sameRevision = !deleted && row.getRevisionId().equals(incoming.getRevisionId());
            if (deleted || !sameRevision || (row.getPartial() && !incoming.getPartial())) {
                Asset written = withAccess(fresh(row, incoming, id, at, now), incoming, at).asset();
                return stored(written);
            }
            if (!incoming.getPartial() && !row.getFingerprint().equals(incoming.getFingerprint())) {
                refusal = LedgerErrors.revisionConflict(id, incoming.getRevisionId());
                return null;
            }
            // A replay, or a partial envelope of the current revision.
            Asset.Builder replayed = row.toBuilder();
            if (incoming.hasObservedAt() && later(incoming.getObservedAt(), row)) {
                replayed.setObservedAt(incoming.getObservedAt());
            }
            AccessApplied applied = withAccess(replayed.build(), incoming, at);
            store.put(applied.asset());
            rowsWritten |= applied.changed();
            return new Recorded(applied.asset(), false, applied.changed(), false, false);
        });
    }

    /** Marks a live row as seen by a run. */
    boolean markSeen(EntityRef ref, String runId) {
        String id = AssetIds.of(ref);
        return write(() -> {
            Asset row = current(id);
            if (row == null || row.getStatus() == AssetStatus.ASSET_STATUS_DELETED) {
                return false;
            }
            Asset marked = seen(row, runId, store.nextPosition(), now());
            store.put(marked);
            return true;
        });
    }

    /**
     * Refreshes the stale rows one control guards, or all of a connection, a
     * page in one hold of the lock. The token names the control to go on with.
     */
    Refreshed refreshAccess(Optional<EntityRef> control, String connectionId, int pageSize, String pageToken) {
        String only = control.map(AssetIds::of).orElse("");
        if (control.isEmpty() && connectionId.isEmpty()) {
            throw LedgerErrors.invalid("connection_id is required when control is unset");
        }
        String guarded = control.isPresent() ? "" : connectionId;
        int limit = inOneHold(pageSize);
        return write(() -> {
            List<Asset> refreshed = new ArrayList<>();
            String controlId = !only.isEmpty() ? only
                    : pageToken.isEmpty() ? store.nextControl(guarded, "") : pageToken;
            int left = limit;
            while (controlId != null && left > 0) {
                Asset row = store.row(controlId);
                List<Asset> stale = store.guarded(controlId, guarded, row == null ? 0 : row.getChangePosition(),
                        left + 1);
                for (Asset found : stale.subList(0, Math.min(left, stale.size()))) {
                    refreshed.add(refreshed(found));
                }
                if (stale.size() > left) {
                    break;
                }
                left -= Math.max(1, stale.size());
                controlId = only.isEmpty() ? store.nextControl(guarded, controlId) : null;
            }
            return new Refreshed(refreshed, controlId == null ? "" : controlId);
        });
    }

    private Asset refreshed(Asset row) {
        long at = store.nextPosition();
        Asset next = row.toBuilder().setRowVersion(at).setAccessPosition(at).build();
        store.put(next);
        rowsWritten = true;
        return next;
    }

    /** Marks one row deleted, with the cascades, and hands over each row marked once it is stored. */
    void delete(EntityRef ref, String runId, String cursor, Optional<Timestamp> observedAt,
            Consumer<Deleted> answer) {
        String id = AssetIds.of(ref);
        Iterator<String> named = List.of(id).iterator();
        sweep(ref.getConnectionId(), (sweep, left) -> {
            if (!named.hasNext()) {
                return 0;
            }
            Asset row = current(named.next());
            if (row == null) {
                observedAt.ifPresent(at -> store.put(neverHeld(ref, runId, cursor, at)));
            } else if (row.getStatus() == AssetStatus.ASSET_STATUS_DELETED) {
                if (observedAt.isPresent() && later(observedAt.get(), row)) {
                    store.put(row.toBuilder().setObservedAt(observedAt.get()).build());
                }
            } else if (observedAt.isEmpty() || !row.hasObservedAt()
                    || compare(observedAt.get(), row.getObservedAt()) >= 0) {
                begin(sweep, row, cursor, marks(runId, observedAt));
            }
            return 1;
        }, answer);
    }

    /** The DELETED row of an entity the ledger held no row for. */
    private Asset neverHeld(EntityRef ref, String runId, String cursor, Timestamp observedAt) {
        long at = store.nextPosition();
        return Asset.newBuilder()
                .setAssetId(AssetIds.of(ref))
                .setRef(ref)
                .setPhase(AssetPhase.ASSET_PHASE_DELETE)
                .setStatus(AssetStatus.ASSET_STATUS_DELETED)
                .setRunId(runId)
                .setCursor(cursor)
                .setDeletedAt(now())
                .setObservedAt(observedAt)
                .setRowVersion(at)
                .setChangePosition(at)
                .setDeletedPosition(at)
                .build();
    }

    /**
     * Marks the rows a sweep listed in full and no run has seen since, and
     * hands over each row marked once it is stored.
     */
    void reconcile(String connectionId, String runId, List<String> kinds, Optional<EntityRef> scope,
            long beginPosition, Optional<Timestamp> observedAt, Consumer<Deleted> answer) {
        if (connectionId.isEmpty()) {
            throw LedgerErrors.invalid("connection_id is required");
        }
        if (kinds.isEmpty()) {
            throw LedgerErrors.invalid("kinds is required");
        }
        if (beginPosition <= 0) {
            throw LedgerErrors.invalid("begin_position is required");
        }
        sweep(connectionId, new Unseen(connectionId, scope.map(AssetIds::of).orElse(""),
                List.copyOf(new LinkedHashSet<>(kinds)), beginPosition, runId, observedAt), answer);
    }

    /**
     * Merges a pass's entries into the checkpoint of its connection: an entry's empty cursor or
     * unset full_sweep_at keeps what is stored for its scope, and one with neither removes the
     * scope's entry. The sweep progress of each scope is removed. Answers the entries of the
     * pass's scopes as stored.
     */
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
            Map<String, Asset> scopes = new HashMap<>();
            for (ScopeCursor cursor : incoming.getCursorsList()) {
                String key = scopeKey(cursor);
                scopes.put(key, key.isEmpty() ? null : current(key));
            }
            dropCursors();
            String connectionId = incoming.getConnectionId();
            TreeMap<String, ScopeCursor> stored = new TreeMap<>(AssetIds.ORDER);
            List<EntityRef> skipped = new ArrayList<>();
            for (ScopeCursor cursor : incoming.getCursorsList()) {
                String key = scopeKey(cursor);
                Asset scopeRow = scopes.get(key);
                if (scopeRow != null && scopeRow.getDeletedPosition() > beginPosition) {
                    skipped.add(cursor.getScope());
                    continue;
                }
                if (cursor.getCursor().isEmpty() && !cursor.hasFullSweepAt()) {
                    store.removeCheckpointEntry(connectionId, key);
                    stored.remove(key);
                    continue;
                }
                ScopeCursor held = store.checkpointEntry(connectionId, key);
                ScopeCursor.Builder merged = cursor.toBuilder().clearSweepCursor().clearSweepBeginPosition();
                if (held != null && cursor.getCursor().isEmpty()) {
                    merged.setCursor(held.getCursor());
                }
                if (held != null && !cursor.hasFullSweepAt() && held.hasFullSweepAt()) {
                    merged.setFullSweepAt(held.getFullSweepAt());
                }
                stored.put(key, merged.build());
                store.putCheckpointEntry(connectionId, new LedgerStore.CheckpointEntry(key, stored.get(key)));
            }
            Checkpoint checkpoint = Checkpoint.newBuilder().setConnectionId(connectionId)
                    .setRunId(incoming.getRunId()).setUpdatedAt(now()).build();
            store.putCheckpoint(checkpoint);
            return new Merged(checkpoint.toBuilder().addAllCursors(stored.values()).build(), skipped);
        });
    }

    /** The entry of a scope after its sweep progress was put, null when there is none, and whether it was left out. */
    record Progress(ScopeCursor entry, boolean skipped) {
    }

    /**
     * Stores where a sweep goes on in the checkpoint entry of its scope, with the position the
     * sweep began at, beside the cursor and the time the entry holds. An empty cursor removes
     * both, and the entry when it holds nothing else.
     */
    Progress putSweepProgress(String connectionId, String runId, Optional<EntityRef> scope, String cursor,
            long beginPosition) {
        if (connectionId.isEmpty()) {
            throw LedgerErrors.invalid("connection_id is required");
        }
        if (runId.isEmpty()) {
            throw LedgerErrors.invalid("run_id is required");
        }
        if (beginPosition <= 0) {
            throw LedgerErrors.invalid("begin_position is required");
        }
        String key = scope.map(AssetIds::of).orElse("");
        return write(() -> {
            Asset scopeRow = key.isEmpty() ? null : current(key);
            dropCursors();
            if (scopeRow != null && scopeRow.getDeletedPosition() > beginPosition) {
                return new Progress(null, true);
            }
            ScopeCursor held = store.checkpointEntry(connectionId, key);
            ScopeCursor.Builder entry = held != null ? held.toBuilder() : ScopeCursor.newBuilder();
            if (held == null) {
                scope.ifPresent(entry::setScope);
            }
            if (cursor.isEmpty()) {
                entry.clearSweepCursor().clearSweepBeginPosition();
            } else {
                entry.setSweepCursor(cursor).setSweepBeginPosition(beginPosition);
            }
            ScopeCursor put = entry.build();
            boolean empty = put.getCursor().isEmpty() && !put.hasFullSweepAt() && put.getSweepCursor().isEmpty();
            if (held == null ? empty : put.equals(held)) {
                return new Progress(held, false);
            }
            if (empty) {
                store.removeCheckpointEntry(connectionId, key);
            } else {
                store.putCheckpointEntry(connectionId, new LedgerStore.CheckpointEntry(key, put));
            }
            store.putCheckpoint(Checkpoint.newBuilder().setConnectionId(connectionId).setRunId(runId)
                    .setUpdatedAt(now()).build());
            return new Progress(empty ? null : put, false);
        });
    }

    /**
     * Lists the checkpoint entries of a connection, a page at a time, the connection-wide one
     * first and then in order of the scope's asset_id. With scopes named, only their entries, those
     * of the scopes recorded under them, those of scopes the ledger holds no row for, and the
     * connection-wide one. A page holds the lock for a batch of entries at a time.
     */
    CheckpointPage checkpoint(String connectionId, List<EntityRef> scopes, int pageSize, String pageToken) {
        Set<String> named = new HashSet<>();
        scopes.forEach(scope -> named.add(AssetIds.of(scope)));
        if (!pageToken.isEmpty() && pageToken.charAt(0) != ':') {
            throw LedgerErrors.invalid("page_token is not one a page answered");
        }
        int limit = pageSize > 0 ? pageSize : batchSize;
        List<ScopeCursor> page = new ArrayList<>();
        Map<String, Boolean> covered = new HashMap<>();
        String after = pageToken.isEmpty() ? null : pageToken.substring(1);
        String last = "";
        int reading = limit < batchSize ? limit + 1 : batchSize;
        while (true) {
            String from = after;
            int most = reading;
            List<LedgerStore.CheckpointEntry> read = read(() -> {
                List<LedgerStore.CheckpointEntry> entries = store.checkpointEntries(connectionId, from, most);
                if (!named.isEmpty()) {
                    entries.forEach(entry -> covered(entry.scopeId(), named, covered));
                }
                return entries;
            });
            for (LedgerStore.CheckpointEntry entry : read) {
                after = entry.scopeId();
                if (!named.isEmpty() && !covered.get(entry.scopeId())) {
                    continue;
                }
                if (page.size() == limit) {
                    return new CheckpointPage(header(connectionId, page), ':' + last);
                }
                page.add(entry.cursor());
                last = entry.scopeId();
            }
            if (read.size() < most) {
                return new CheckpointPage(header(connectionId, page), "");
            }
            reading = batchSize;
        }
    }

    /**
     * Whether an entry's scope is connection-wide, is one of those named, is recorded under one of
     * them, or has a place the ledger does not know.
     */
    private boolean covered(String scopeId, Set<String> named, Map<String, Boolean> known) {
        Set<String> path = new HashSet<>();
        String at = scopeId;
        boolean covered;
        while (true) {
            Boolean answer = known.get(at);
            if (answer != null) {
                covered = answer;
                break;
            }
            path.add(at);
            Asset row = at.isEmpty() || named.contains(at) ? null : store.row(at);
            if (row == null) {
                covered = true;
                break;
            }
            at = row.hasScope() ? AssetIds.of(row.getScope()) : null;
            if (at == null || path.contains(at)) {
                covered = false;
                break;
            }
        }
        for (String step : path) {
            known.put(step, covered);
        }
        return covered;
    }

    /** The checkpoint of a connection with some of its entries. */
    private Checkpoint header(String connectionId, List<ScopeCursor> entries) {
        Checkpoint stored = read(() -> store.checkpoint(connectionId));
        return (stored != null ? stored.toBuilder() : Checkpoint.newBuilder().setConnectionId(connectionId))
                .addAllCursors(entries).build();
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

    /** Records how a hook ended on a row when the row still is where the invocation started. */
    HookRecorded recordHookRun(EntityRef ref, HookRun run, long deletedPosition) {
        String id = AssetIds.of(ref);
        if (run.getHookId().isEmpty()) {
            throw LedgerErrors.invalid("hook_run.hook_id is required");
        }
        if (run.getRevisionId().isEmpty()) {
            throw LedgerErrors.invalid("hook_run.revision_id is required");
        }
        switch (run.getResult()) {
            case HOOK_RESULT_COMPLETED, HOOK_RESULT_FAILED, HOOK_RESULT_TIMED_OUT -> {
            }
            default -> throw LedgerErrors.invalid("hook_run.result must be COMPLETED, FAILED or TIMED_OUT");
        }
        return write(() -> {
            Asset row = current(id);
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
            runs.add(run.hasEndedAt() ? run : run.toBuilder().setEndedAt(now()).build());
            runs.sort((a, b) -> a.getHookId().compareTo(b.getHookId()));
            Asset next = row.toBuilder().clearHookRuns().addAllHookRuns(runs).build();
            store.put(next);
            return new HookRecorded(next, true);
        });
    }

    /**
     * Lists the rows a request selects, a page at a time, in asset_id order.
     * A page holds the lock for a batch of rows at a time.
     */
    Page list(ListAssetsRequest request) {
        int limit = request.getPageSize() > 0 ? request.getPageSize() : batchSize;
        Set<String> kinds = Set.copyOf(request.getKindsList());
        String accessControl = request.hasAccessControl() ? AssetIds.of(request.getAccessControl()) : "";
        if (request.hasDerivedFrom()) {
            AssetIds.of(request.getDerivedFrom());
        }
        if (request.hasScope()) {
            AssetIds.of(request.getScope());
        }
        List<Asset> page = new ArrayList<>();
        String after = request.getPageToken();
        int reading = limit < batchSize ? limit + 1 : batchSize;
        while (true) {
            String from = after;
            int most = reading;
            List<LedgerStore.Listed> read = read(() -> store.after(from, request, most));
            for (LedgerStore.Listed entry : read) {
                Asset row = entry.row();
                if (row != null && !receiptOnly(row) && matches(row, request, kinds, accessControl)) {
                    if (page.size() == limit) {
                        return new Page(page, page.get(limit - 1).getAssetId());
                    }
                    page.add(row);
                }
                after = entry.assetId();
            }
            if (read.size() < most) {
                return new Page(page, "");
            }
            reading = batchSize;
        }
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
        Set<String> kinds = Set.copyOf(kindList);
        return unsettled("binding:" + bindingId, connectionId, new Paging(afterPosition, pageSize, pageToken),
                filter(resolveAccess ? "access" : "change", afterPosition, List.of(), kinds),
                (from, limit) -> store.versions(connectionId, from, kinds, limit),
                row -> !receiptOnly(row) && due(row, bindingId, afterPosition, resolveAccess));
    }

    /**
     * Lists the rows of a connection a POST hook has still to run on, in
     * change_position order. One call examines at most a page of the rows
     * written after the hook's mark, and moves the mark over the rows it
     * finds not due before the first due one.
     */
    Page hookDue(ListHookDueRequest request) {
        String connectionId = request.getConnectionId();
        if (connectionId.isEmpty()) {
            throw LedgerErrors.invalid("connection_id is required");
        }
        if (request.getHookId().isEmpty()) {
            throw LedgerErrors.invalid("hook_id is required");
        }
        Set<String> kinds = Set.copyOf(request.getKindsList());
        Set<String> parsed = Set.copyOf(request.getParsePublishedBindingIdsList());
        return unsettled("hook:" + request.getHookId(), connectionId,
                new Paging(request.getAfterPosition(), request.getPageSize(), request.getPageToken()),
                filter(request.getContentKeyed() ? "content" : "revision", request.getAfterPosition(),
                        List.of(Set.of(request.getHookVersion()), parsed), kinds),
                (from, limit) -> store.changes(connectionId, from, kinds, limit),
                row -> !receiptOnly(row) && hookDue(row, request, parsed));
    }

    /** Where a paged read of what a reader has still to do starts, and how much of it one page examines. */
    private record Paging(long afterPosition, int pageSize, String pageToken) {
    }

    /** Reads the rows after a position, in the order of their positions. */
    private interface Scan {
        List<LedgerStore.Positioned> after(long position, int limit);
    }

    /**
     * Reads one page of the rows that are due for a reader, from its mark
     * on, and moves the mark over the rows found not due before the first
     * due one.
     */
    private Page unsettled(String reader, String connectionId, Paging paging, String filter, Scan scan,
            Predicate<Asset> due) {
        if (paging.afterPosition() < 0) {
            throw LedgerErrors.invalid("after_position is negative");
        }
        long token;
        try {
            token = paging.pageToken().isEmpty() ? 0 : Long.parseLong(paging.pageToken());
        } catch (NumberFormatException e) {
            throw LedgerErrors.invalid("page_token is not one this ledger returned");
        }
        if (token < 0) {
            throw LedgerErrors.invalid("page_token is not one this ledger returned");
        }
        int limit = inOneHold(paging.pageSize());
        return read(() -> {
            LedgerStore.Mark mark = store.mark(reader, connectionId);
            long settled = mark != null && mark.filter().equals(filter) ? mark.position() : paging.afterPosition();
            long from = Math.max(token, settled);
            boolean settling = from == settled;
            long reached = from;
            List<Asset> found = new ArrayList<>();
            List<LedgerStore.Positioned> examined = scan.after(from, limit);
            for (LedgerStore.Positioned entry : examined) {
                if (entry.row() != null && due.test(entry.row())) {
                    found.add(entry.row());
                    settling = false;
                } else if (settling) {
                    settled = entry.position();
                }
                reached = entry.position();
            }
            if (mark == null || !mark.filter().equals(filter) || mark.position() != settled) {
                store.putMark(reader, connectionId, new LedgerStore.Mark(filter, settled));
            }
            return new Page(found, examined.size() < limit ? "" : Long.toString(reached));
        });
    }

    /** Lists what was recorded for one entity, newest first. */
    Page revisions(EntityRef ref, int pageSize, String pageToken) {
        String id = AssetIds.of(ref);
        int limit = pageSize > 0 ? pageSize : batchSize;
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
     * Registers a callback that runs after every call that gave a row a
     * row_version. It runs while the ledger is held, so it must not wait.
     *
     * @return the way to end it
     */
    Runnable watch(Runnable watcher) {
        watchers.add(watcher);
        return () -> watchers.remove(watcher);
    }

    /** A part of the rows written: those that hold a revision, and the row_version the next part starts after. */
    record Written(List<Asset> rows, long reached, boolean last) {
    }

    /**
     * Reads the next batch of the rows written after a position, as they are now, in row_version order.
     */
    Written written(String connectorId, String connectionId, long afterPosition) {
        return read(() -> {
            List<LedgerStore.Positioned> batch = store.versions(connectionId, afterPosition, Set.of(), batchSize);
            List<Asset> rows = new ArrayList<>();
            for (LedgerStore.Positioned entry : batch) {
                Asset row = entry.row();
                if (!row.getRevisionId().isEmpty()
                        && (connectorId.isEmpty() || connectorId.equals(row.getRef().getConnectorId()))) {
                    rows.add(row);
                }
            }
            return new Written(rows, batch.isEmpty() ? afterPosition : batch.getLast().position(),
                    batch.size() < batchSize);
        });
    }

    // ---- rules -------------------------------------------------------------

    private record AccessApplied(Asset asset, boolean changed) {
    }

    private Recorded stored(Asset asset) {
        store.put(asset);
        store.remember(asset);
        rowsWritten = true;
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

    private static Asset seen(Asset row, String runId, long at, Timestamp now) {
        Asset.Builder next = row.toBuilder().setSeenPosition(at).setLastSeenAt(now);
        if (!runId.isEmpty()) {
            next.setRunId(runId);
        }
        return next.build();
    }

    private boolean staleSource(SourceGuard guard) {
        Asset source = current(AssetIds.of(guard.getSource()));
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

    // ---- deletes and their cascades ----------------------------------------

    /** A cascade with rows still to mark. */
    private static final class Cascading {

        private final long position;
        private final String connectionId;
        /** The call that marks its rows; null when that call failed. */
        private Sweep sweep;
        /** Rows it marked that no call has answered. */
        private final List<Deleted> marked = new ArrayList<>();

        Cascading(long position, String connectionId, Sweep sweep) {
            this.position = position;
            this.connectionId = connectionId;
            this.sweep = sweep;
        }

        String connectionId() {
            return connectionId;
        }
    }

    /** One DeleteAsset, Reconcile or ReconcileScope call. */
    private static final class Sweep {

        private final String connectionId;
        /** Position of the cascade it is at; 0 when it is at none. */
        private long cascade;
        /** Rows stored in the last hold of the lock. */
        private final List<Deleted> marked = new ArrayList<>();

        Sweep(String connectionId) {
            this.connectionId = connectionId;
        }
    }

    /** What a sweep deletes, apart from the cascades. */
    private interface Named {

        /**
         * Looks at the next row and marks it when it is to be deleted.
         *
         * @param sweep the call
         * @param left the most rows to read
         * @return 0 when no row was left to look at
         */
        int next(Sweep sweep, int left);
    }

    /** The rows of some kinds and one scope that no run has seen since a pass began. */
    private final class Unseen implements Named {

        private final String connectionId;
        private final String scopeId;
        private final Iterator<String> kinds;
        private final long beginPosition;
        private final String runId;
        private final Optional<Timestamp> observedAt;
        private final ArrayDeque<LedgerStore.Seen> found = new ArrayDeque<>();
        private String kind;
        private long reached;

        Unseen(String connectionId, String scopeId, List<String> kinds, long beginPosition, String runId,
                Optional<Timestamp> observedAt) {
            this.connectionId = connectionId;
            this.scopeId = scopeId;
            this.kinds = kinds.iterator();
            this.beginPosition = beginPosition;
            this.runId = runId;
            this.observedAt = observedAt;
        }

        @Override
        public int next(Sweep sweep, int left) {
            if (!found.isEmpty()) {
                Asset row = current(found.remove().assetId());
                if (row.getStatus() != AssetStatus.ASSET_STATUS_DELETED && !receiptOnly(row)
                        && row.getSeenPosition() < beginPosition) {
                    begin(sweep, row, "", marks(runId, observedAt));
                }
                return 1;
            }
            if (kind == null) {
                if (!kinds.hasNext()) {
                    return 0;
                }
                kind = kinds.next();
                reached = 0;
            }
            List<LedgerStore.Seen> page = store.unseen(connectionId, scopeId, kind, reached, beginPosition, left);
            found.addAll(page);
            if (page.size() < left) {
                kind = null;
            } else {
                reached = page.get(left - 1).seenPosition();
            }
            return 1;
        }
    }

    /**
     * Marks the rows a call names and those under them, a batch in each hold
     * of the lock, then finishes the cascades failed calls left on the
     * connection. Rows are handed over once they are stored.
     */
    private void sweep(String connectionId, Named named, Consumer<Deleted> answer) {
        Sweep sweep = new Sweep(connectionId);
        try {
            boolean more = true;
            while (more) {
                more = write(() -> step(sweep, named));
                sweep.marked.forEach(answer);
                sweep.marked.clear();
            }
        } finally {
            lock.lock();
            try {
                cascading.values().stream().filter(cascade -> cascade.sweep == sweep)
                        .forEach(cascade -> cascade.sweep = null);
            } finally {
                lock.unlock();
            }
        }
    }

    /** Marks the next batch of a sweep; false when nothing is left to mark. */
    private boolean step(Sweep sweep, Named named) {
        int left = batchSize;
        while (left > 0) {
            if (sweep.cascade > 0) {
                left -= advance(sweep, left);
            } else {
                int looked = named.next(sweep, left);
                if (looked == 0 && !resume(sweep)) {
                    return false;
                }
                left -= looked;
            }
        }
        long at = sweep.cascade;
        if (at > 0) {
            onceStored.add(() -> {
                Cascading open = cascading.get(at);
                sweep.marked.addAll(open.marked);
                open.marked.clear();
            });
        }
        return true;
    }

    /** Takes over a cascade a failed call left on the sweep's connection; false when there is none. */
    private boolean resume(Sweep sweep) {
        for (Cascading left : cascading.values()) {
            if (left.sweep == null && left.connectionId.equals(sweep.connectionId)) {
                left.sweep = sweep;
                sweep.cascade = left.position;
                return true;
            }
        }
        return false;
    }

    /** What a delete sets on every row it marks: run_id, deleted_at and observed_at. */
    private Asset marks(String runId, Optional<Timestamp> observedAt) {
        Asset.Builder marks = Asset.newBuilder().setRunId(runId).setDeletedAt(now());
        observedAt.ifPresent(marks::setObservedAt);
        return marks.build();
    }

    /** Marks a live row deleted and begins its cascade, for the sweep to go on with. */
    private void begin(Sweep sweep, Asset row, String cursor, Asset marks) {
        long at = store.nextPosition();
        Asset deleted = mark(row, at, cursor, marks);
        onceStored.add(() -> sweep.marked.add(new Deleted(deleted, false)));
        String connectionId = row.getRef().getConnectionId();
        if (under(deleted, at, connectionId, marks)) {
            sweep.cascade = at;
            onceStored.add(() -> cascading.put(at, new Cascading(at, connectionId, sweep)));
        }
    }

    /**
     * Marks rows under the row the sweep's cascade added last, or ends the
     * cascade when no row is left under any.
     *
     * @return the rows read
     */
    private int advance(Sweep sweep, int left) {
        long at = sweep.cascade;
        LedgerStore.Cascade cascade = store.cascade(at);
        if (cascade == null) {
            sweep.cascade = 0;
            onceStored.add(() -> sweep.marked.addAll(cascading.remove(at).marked));
            return 0;
        }
        List<String> page = store.dependents(cascade.parentId(), cascade.reached(), left);
        for (String id : page) {
            settled(store.row(id), new HashSet<>());
        }
        if (page.size() < left) {
            store.removeCascade(cascade);
        } else {
            store.putCascade(new LedgerStore.Cascade(cascade.parentId(), at, cascade.connectionId(),
                    page.get(left - 1), cascade.marks()));
        }
        return Math.max(1, page.size());
    }

    /** The row as every delete stored so far leaves it: one a cascade has still to reach is marked now. */
    private Asset current(String id) {
        Asset row = store.row(id);
        return row == null || cascading.isEmpty() ? row : settled(row, new HashSet<>());
    }

    /**
     * Marks a live row that a cascade covers: a parent of it, by scope or by
     * lineage, was marked, and no run has seen the row since the cascade
     * began. Parents are settled first.
     */
    private Asset settled(Asset row, Set<String> visited) {
        if (row.getStatus() == AssetStatus.ASSET_STATUS_DELETED || !visited.add(row.getAssetId())) {
            return row;
        }
        LedgerStore.Cascade first = null;
        for (String parentId : parents(row)) {
            Asset parent = store.row(parentId);
            if (parent != null) {
                settled(parent, visited);
            }
            for (LedgerStore.Cascade cascade : store.cascades(parentId)) {
                if (row.getSeenPosition() < cascade.position()
                        && (first == null || cascade.position() < first.position())) {
                    first = cascade;
                }
            }
        }
        if (first == null) {
            return row;
        }
        long began = first.position();
        Asset deleted = mark(row, store.nextPosition(), "", first.marks());
        onceStored.add(() -> cascading.get(began).marked.add(new Deleted(deleted, true)));
        under(deleted, began, first.connectionId(), first.marks());
        return deleted;
    }

    private static Set<String> parents(Asset row) {
        Set<String> parents = new LinkedHashSet<>();
        if (row.hasScope()) {
            parents.add(AssetIds.of(row.getScope()));
        }
        row.getLineage().getDerivedFromList().forEach(source -> parents.add(AssetIds.of(source.getRef())));
        return parents;
    }

    /** Stores a live row as deleted at a position. */
    private Asset mark(Asset row, long at, String cursor, Asset marks) {
        Asset.Builder next = row.toBuilder()
                .setPhase(AssetPhase.ASSET_PHASE_DELETE)
                .setStatus(AssetStatus.ASSET_STATUS_DELETED)
                .setDeletedAt(marks.getDeletedAt())
                .setRowVersion(at)
                .setChangePosition(at)
                .setDeletedPosition(at)
                .clearHookRuns()
                .clearErrorMessage();
        if (!marks.getRunId().isEmpty()) {
            next.setRunId(marks.getRunId());
        }
        if (!cursor.isEmpty()) {
            next.setCursor(cursor);
        }
        if (marks.hasObservedAt() && later(marks.getObservedAt(), row)) {
            next.setObservedAt(marks.getObservedAt());
        }
        Asset deleted = next.build();
        store.put(deleted);
        store.remember(deleted);
        rowsWritten = true;
        withoutCursor.add(deleted);
        return deleted;
    }

    /** Leaves the rows under a deleted row to its cascade; false when there are none. */
    private boolean under(Asset deleted, long position, String connectionId, Asset marks) {
        if (store.dependents(deleted.getAssetId(), "", 1).isEmpty()) {
            return false;
        }
        store.putCascade(new LedgerStore.Cascade(deleted.getAssetId(), position, connectionId, "", marks));
        return true;
    }

    /** Removes the entries of the scopes deleted since the last call from their checkpoints. */
    private void dropCursors() {
        Map<String, Set<String>> deleted = new HashMap<>();
        for (Asset scope : withoutCursor) {
            deleted.computeIfAbsent(scope.getRef().getConnectionId(), key -> new HashSet<>()).add(scope.getAssetId());
        }
        withoutCursor.clear();
        deleted.forEach((connectionId, scopes) -> {
            boolean removed = false;
            for (String scopeId : scopes) {
                removed |= store.removeCheckpointEntry(connectionId, scopeId);
            }
            if (removed) {
                store.putCheckpoint(store.checkpoint(connectionId).toBuilder().setUpdatedAt(now()).build());
            }
        });
    }

    // ---- fields -------------------------------------------------------------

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

    /** Whether a POST hook has still to run on a live row that derives from nothing. */
    private static boolean hookDue(Asset row, ListHookDueRequest hook, Set<String> parsePublished) {
        if (row.getSelfWrite() && !parsePublished.contains(row.getLastWriteBindingId())) {
            return false;
        }
        for (HookRun run : row.getHookRunsList()) {
            if (run.getHookId().equals(hook.getHookId()) && run.getHookVersion().equals(hook.getHookVersion())) {
                return hook.getContentKeyed() && !row.getContentRevisionId().isEmpty()
                        ? !run.getContentRevisionId().equals(row.getContentRevisionId())
                        : !run.getRevisionId().equals(row.getRevisionId());
            }
        }
        return true;
    }

    /** Names what a reader selects, so a mark is used only for the selection it was stored under. */
    private static String filter(String mode, long afterPosition, List<Set<String>> ids, Set<String> kinds) {
        List<Set<String>> parts = new ArrayList<>(ids);
        parts.add(kinds);
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update((afterPosition + " " + mode).getBytes(StandardCharsets.UTF_8));
            for (Set<String> part : parts) {
                digest.update((byte) 1);
                for (String value : new TreeSet<>(part)) {
                    digest.update((byte) 0);
                    digest.update(value.getBytes(StandardCharsets.UTF_8));
                }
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
