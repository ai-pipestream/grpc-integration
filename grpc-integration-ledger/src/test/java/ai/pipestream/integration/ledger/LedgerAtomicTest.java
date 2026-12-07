package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ScopeCursor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

import static ai.pipestream.integration.ledger.LedgerFixtures.asset;
import static ai.pipestream.integration.ledger.LedgerFixtures.ref;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A call that fails part-way stores nothing and tells no watcher. */
class LedgerAtomicTest {

    private static final EntityRef SPACE = ref("space", "S1");
    private static final EntityRef PAGE = ref("page", "1");

    /** A store that fails the put after a set number of them. */
    private static final class FailingStore implements LedgerStore {

        private final LedgerStore store;
        private int putsUntilFailure = Integer.MAX_VALUE;

        FailingStore(LedgerStore store) {
            this.store = store;
        }

        @Override
        public <T> T atomic(Supplier<T> work) {
            return store.atomic(work);
        }

        @Override
        public long nextPosition() {
            return store.nextPosition();
        }

        @Override
        public Asset row(String assetId) {
            return store.row(assetId);
        }

        @Override
        public void put(Asset row) {
            if (putsUntilFailure-- == 0) {
                throw new IllegalStateException("the disk is full");
            }
            store.put(row);
        }

        @Override
        public void remember(Asset entry) {
            store.remember(entry);
        }

        @Override
        public List<Asset> history(String assetId, int offset, int limit) {
            return store.history(assetId, offset, limit);
        }

        @Override
        public int historySize(String assetId) {
            return store.historySize(assetId);
        }

        @Override
        public String revisionAt(String assetId, long rowVersion) {
            return store.revisionAt(assetId, rowVersion);
        }

        @Override
        public Checkpoint checkpoint(String connectionId) {
            return store.checkpoint(connectionId);
        }

        @Override
        public void putCheckpoint(Checkpoint checkpoint) {
            store.putCheckpoint(checkpoint);
        }

        @Override
        public List<Asset> after(String assetId, ListAssetsRequest filter, int limit) {
            return store.after(assetId, filter, limit);
        }

        @Override
        public List<Asset> dependents(EntityRef parent) {
            return store.dependents(parent);
        }

        @Override
        public List<Asset> unseen(String connectionId, Set<String> kinds, Optional<EntityRef> scope,
                long beginPosition) {
            return store.unseen(connectionId, kinds, scope, beginPosition);
        }

        @Override
        public List<Asset> stale(String controlId, String connectionId, int limit) {
            return store.stale(controlId, connectionId, limit);
        }

        @Override
        public void close() {
            store.close();
        }
    }

    private FailingStore store;
    private Ledger ledger;

    /** Opens the store the tests run against. */
    LedgerStore openStore() throws Exception {
        return new MemoryLedgerStore();
    }

    @BeforeEach
    void open() throws Exception {
        store = new FailingStore(openStore());
        ledger = new Ledger(store, new LedgerFixtures.TestClock());
    }

    @AfterEach
    void close() {
        ledger.close();
    }

    @Test
    void aCascadeThatFailsPartWayLeavesEveryRowTheCheckpointAndThePositionAsTheyWere() {
        Asset space = ledger.record(asset(SPACE, "1").build(), Optional.empty()).asset();
        Asset page = ledger.record(asset(PAGE, "1").setScope(SPACE).build(), Optional.empty()).asset();
        Checkpoint checkpoint = ledger.putCheckpoint(Checkpoint.newBuilder()
                .setConnectionId("c1").setRunId("run-1")
                .addCursors(ScopeCursor.newBuilder().setScope(SPACE).setCursor("s")).build(),
                ledger.takePosition()).checkpoint();
        long before = ledger.takePosition();
        List<Asset> streamed = new ArrayList<>();
        ledger.watch(streamed::add);

        store.putsUntilFailure = 1;
        assertThatThrownBy(() -> ledger.delete(SPACE, "run-2", "", Optional.empty()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("the disk is full");
        store.putsUntilFailure = Integer.MAX_VALUE;

        assertThat(ledger.get(SPACE)).contains(space);
        assertThat(ledger.get(PAGE)).contains(page);
        assertThat(ledger.revisions(SPACE, 0, "").assets()).containsExactly(space);
        assertThat(ledger.checkpoint("c1")).isEqualTo(checkpoint);
        assertThat(streamed).isEmpty();
        assertThat(ledger.takePosition()).isEqualTo(before + 1);
    }

    @Test
    void theSameCallSucceedsOnceTheStoreWorksAgain() {
        ledger.record(asset(SPACE, "1").build(), Optional.empty());
        ledger.record(asset(PAGE, "1").setScope(SPACE).build(), Optional.empty());
        store.putsUntilFailure = 1;
        assertThatThrownBy(() -> ledger.delete(SPACE, "run-2", "", Optional.empty()))
                .isInstanceOf(IllegalStateException.class);
        store.putsUntilFailure = Integer.MAX_VALUE;

        List<Ledger.Deleted> marked = ledger.delete(SPACE, "run-2", "", Optional.empty());

        assertThat(marked).extracting(deleted -> deleted.asset().getRef())
                .containsExactly(SPACE, PAGE);
        assertThat(ledger.get(PAGE).orElseThrow().getStatus())
                .isEqualTo(AssetStatus.ASSET_STATUS_DELETED);
    }

    @Test
    void aRevisionConflictStillStoresThatTheRowWasSeen() {
        Asset first = ledger.record(asset(PAGE, "1").build(), Optional.empty()).asset();

        assertThatThrownBy(() -> ledger.record(asset(PAGE, "1").setFingerprint("other").build(),
                Optional.empty())).isInstanceOf(io.grpc.StatusRuntimeException.class);

        assertThat(ledger.get(PAGE).orElseThrow().getSeenPosition())
                .isGreaterThan(first.getSeenPosition());
    }
}
