package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.DeliveryAck;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ListAssetsRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static ai.pipestream.integration.ledger.LedgerFixtures.access;
import static ai.pipestream.integration.ledger.LedgerFixtures.asset;
import static ai.pipestream.integration.ledger.LedgerFixtures.delete;
import static ai.pipestream.integration.ledger.LedgerFixtures.reconcile;
import static ai.pipestream.integration.ledger.LedgerFixtures.ref;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * On a scope of many rows no call holds the lock for more than a batch, and
 * a call that waits for the lock has it after the batch in progress.
 */
class LedgerHoldTest {

    static final EntityRef SPACE = ref("space", "S1");
    static final EntityRef ACL = ref("space-acl", "S1");
    private static final int ROWS = 20_000;
    private static final int BATCH = 100;

    private final LedgerFixtures.TestClock clock = new LedgerFixtures.TestClock();
    private HoldingStore store;
    private Ledger ledger;

    /** Opens the store the tests run against. */
    LedgerStore openStore() throws Exception {
        return new MemoryLedgerStore();
    }

    @BeforeEach
    void open() throws Exception {
        store = new HoldingStore(openStore());
        seed(store, clock, ROWS);
        ledger = new Ledger(store, clock, BATCH);
        store.reset();
    }

    @AfterEach
    void close() {
        ledger.close();
    }

    /** Stores a space, its access control and a number of pages of the space, all guarded by that control. */
    static void seed(LedgerStore store, LedgerFixtures.TestClock clock, int pages) {
        List<Asset> rows = new ArrayList<>();
        long last;
        try (Ledger source = new Ledger(clock)) {
            rows.add(source.record(asset(SPACE, "1").build(), Optional.empty()).asset());
            rows.add(source.record(asset(ACL, "1").build(), Optional.empty()).asset());
            for (int i = 0; i < pages; i++) {
                rows.add(source.record(asset(page(i), "1").setScope(SPACE).setAccess(access(ACL)).build(),
                        Optional.empty()).asset());
            }
            last = source.takePosition();
        }
        store.atomic(() -> {
            rows.forEach(store::put);
            long position;
            do {
                position = store.nextPosition();
            } while (position < last);
            return null;
        });
    }

    static EntityRef page(int number) {
        return ref("page", "p%06d".formatted(number));
    }

    /** Runs a call with a write that starts to wait for the lock in the call's second hold. */
    private void besideAWrite(Runnable call) throws Exception {
        store.reset();
        store.queueDuring(1, () -> ledger.record(asset(ref("page", "beside"), "1").build(), Optional.empty()));
        call.run();
        store.joinQueued();
        assertThat(store.holdsOfQueued()).containsExactly(2);
        assertThat(store.holds()).hasSizeGreaterThan(ROWS / BATCH);
        assertThat(store.holds()).allSatisfy(hold -> assertThat(hold.rows()).isLessThanOrEqualTo(4 * BATCH));
    }

    private static ListAssetsRequest.Builder pages() {
        return ListAssetsRequest.newBuilder().setConnectionId("c1").addKinds("page");
    }

    @Test
    void aWriteWaitsForOneBatchOfAListThatFindsNothing() throws Exception {
        besideAWrite(() -> assertThat(ledger.list(pages().setProducerId("parse").build()).assets()).isEmpty());
    }

    @Test
    void aWriteWaitsForOneBatchOfAListOfOnePageThatHoldsEveryRow() throws Exception {
        besideAWrite(() -> {
            Ledger.Page page = ledger.list(pages().setPageSize(Integer.MAX_VALUE).build());
            assertThat(page.assets().stream().limit(ROWS)).extracting(Asset::getRef).doesNotHaveDuplicates()
                    .contains(page(0), page(ROWS - 1));
            assertThat(page.nextPageToken()).isEmpty();
        });
    }

    @Test
    void aWriteWaitsForOneBatchOfTheReconcileOfAScope() throws Exception {
        long begin = ledger.takePosition();
        besideAWrite(() -> assertThat(reconcile(ledger, "c1", "run-2", List.of("page"), Optional.of(SPACE), begin,
                Optional.empty())).hasSize(ROWS));
        assertThat(ledger.get(ref("page", "beside")).orElseThrow().getStatus())
                .isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
    }

    @Test
    void aWriteWaitsForOneBatchOfAReconcileThatTakesAScopeAlong() throws Exception {
        long begin = ledger.takePosition();
        besideAWrite(() -> assertThat(reconcile(ledger, "c1", "run-2", List.of("space"), Optional.empty(), begin,
                Optional.empty())).hasSize(ROWS + 1));
    }

    @Test
    void aWriteWaitsForOneBatchOfTheDeleteOfAScope() throws Exception {
        besideAWrite(() -> assertThat(delete(ledger, SPACE, "run-2", "", Optional.empty())).hasSize(ROWS + 1));
    }

    @Test
    void aReconcileThatFindsEveryRowSeenReadsNoneOfThem() {
        List<Ledger.Deleted> marked = reconcile(ledger, "c1", "run-2", List.of("page"), Optional.of(SPACE), 1,
                Optional.empty());

        assertThat(marked).isEmpty();
        assertThat(store.holds()).hasSize(1);
        assertThat(store.holds().get(0).rows()).isZero();
    }

    @Test
    void aWriteWaitsForOnePageOfARefreshWhateverSizeIsAskedFor() throws Exception {
        ledger.record(asset(ACL, "2").build(), Optional.empty());

        besideAWrite(() -> {
            String token = "";
            int refreshed = 0;
            do {
                Ledger.Refreshed page = ledger.refreshAccess(Optional.of(ACL), "", Integer.MAX_VALUE, token);
                assertThat(page.assets()).hasSizeLessThanOrEqualTo(BATCH);
                refreshed += page.assets().size();
                token = page.nextPageToken();
            } while (!token.isEmpty());
            assertThat(refreshed).isEqualTo(ROWS);
        });
    }

    @Test
    void aWriteWaitsForOnePageOfADeliveryRoundWhateverSizeIsAskedFor() throws Exception {
        besideAWrite(() -> {
            String token = "";
            int due = 0;
            do {
                Ledger.Page page = ledger.undelivered("c1", "b1", List.of("page"), 0, false, Integer.MAX_VALUE, token);
                assertThat(page.assets()).hasSizeLessThanOrEqualTo(BATCH);
                due += page.assets().size();
                token = page.nextPageToken();
            } while (!token.isEmpty());
            // The write beside the round is due as well.
            assertThat(due).isEqualTo(ROWS + 1);
        });
    }

    @Test
    void aWriteWaitsForOneAckOfADeliveryRound() throws Exception {
        List<Asset> due = ledger.undelivered("c1", "b1", List.of("page"), 0, false, 0, "").assets();
        assertThat(due).hasSizeGreaterThan(BATCH / 2);
        store.reset();
        store.queueDuring(1, () -> ledger.record(asset(ref("page", "beside"), "1").build(), Optional.empty()));

        for (Asset row : due) {
            ledger.recordDelivery(row.getRef(), "b1", row.getRowVersion(),
                    Optional.of(DeliveryAck.getDefaultInstance()), "");
        }

        store.joinQueued();
        assertThat(store.holdsOfQueued()).containsExactly(2);
        assertThat(store.holds()).hasSize(due.size() + 1)
                .allSatisfy(hold -> assertThat(hold.rows()).isEqualTo(1));
    }

    @Test
    void aRefreshThatFindsNothingStaleReadsNoneOfTheRowsGuarded() {
        assertThat(ledger.refreshAccess(Optional.of(ACL), "", 0, "").nextPageToken()).isEmpty();
        assertThat(ledger.refreshAccess(Optional.empty(), "c1", 0, "").nextPageToken()).isEmpty();

        assertThat(store.holds()).extracting(HoldingStore.Hold::rows).containsExactly(0, 0);
    }

    @Test
    void aPageOfUndeliveredRowsAndOfTheRowsWrittenIsNoLargerThanABatch() {
        Ledger.Page due = ledger.undelivered("c1", "b1", List.of(), 0, false, Integer.MAX_VALUE, "");

        assertThat(due.assets()).hasSize(BATCH);
        assertThat(due.nextPageToken()).isNotEmpty();
        assertThat(ledger.written("", "c1", 0).rows()).hasSize(BATCH);
        assertThat(ledger.written("", "", 0).last()).isFalse();
    }

    @Test
    void aBatchHoldsAtLeastOneRow() {
        for (int size : new int[] {0, -1}) {
            assertThatThrownBy(() -> new Ledger(size))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("batchSize");
        }
    }
}
