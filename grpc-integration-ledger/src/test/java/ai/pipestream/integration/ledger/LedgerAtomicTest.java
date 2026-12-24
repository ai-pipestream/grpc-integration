package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ScopeCursor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static ai.pipestream.integration.ledger.LedgerFixtures.asset;
import static ai.pipestream.integration.ledger.LedgerFixtures.delete;
import static ai.pipestream.integration.ledger.LedgerFixtures.ref;
import static ai.pipestream.integration.ledger.LedgerFixtures.stored;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A call that fails part-way stores nothing and tells no watcher. */
class LedgerAtomicTest {

    private static final EntityRef SPACE = ref("space", "S1");
    private static final EntityRef PAGE = ref("page", "1");

    /** A store that fails the put after a set number of them. */
    private static final class FailingStore extends ForwardingStore {

        private int putsUntilFailure = Integer.MAX_VALUE;

        FailingStore(LedgerStore store) {
            super(store);
        }

        @Override
        public void put(Asset row) {
            if (putsUntilFailure-- == 0) {
                throw new IllegalStateException("the disk is full");
            }
            super.put(row);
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
        ledger = new Ledger(store, new LedgerFixtures.TestClock(), Ledger.DEFAULT_BATCH_SIZE);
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
        List<Asset> due = ledger.undelivered("c1", "b1", List.of(), 0, false, 0, "").assets();
        AtomicInteger told = new AtomicInteger();
        ledger.watch(told::incrementAndGet);

        store.putsUntilFailure = 1;
        assertThatThrownBy(() -> delete(ledger, SPACE, "run-2", "", Optional.empty()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("the disk is full");
        store.putsUntilFailure = Integer.MAX_VALUE;

        assertThat(ledger.get(SPACE)).contains(space);
        assertThat(ledger.get(PAGE)).contains(page);
        assertThat(ledger.revisions(SPACE, 0, "").assets()).containsExactly(space);
        assertThat(stored(ledger)).isEqualTo(checkpoint);
        assertThat(due).containsExactly(space, page);
        assertThat(ledger.undelivered("c1", "b1", List.of(), 0, false, 0, "").assets()).isEqualTo(due);
        assertThat(told).hasValue(0);
        assertThat(ledger.takePosition()).isEqualTo(before + 1);
    }

    @Test
    void theSameCallSucceedsOnceTheStoreWorksAgain() {
        ledger.record(asset(SPACE, "1").build(), Optional.empty());
        ledger.record(asset(PAGE, "1").setScope(SPACE).build(), Optional.empty());
        store.putsUntilFailure = 1;
        assertThatThrownBy(() -> delete(ledger, SPACE, "run-2", "", Optional.empty()))
                .isInstanceOf(IllegalStateException.class);
        store.putsUntilFailure = Integer.MAX_VALUE;

        List<Ledger.Deleted> marked = delete(ledger, SPACE, "run-2", "", Optional.empty());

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
