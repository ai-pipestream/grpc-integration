package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.DeliveryAck;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ListAssetsRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static ai.pipestream.integration.ledger.LedgerFixtures.asset;
import static ai.pipestream.integration.ledger.LedgerFixtures.ref;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Delivery over a connection of 100,000 delivered rows: a binding's rounds
 * read only the rows written since, a bounded page at a time, also beside
 * recording. The times are logged and not compared, because they follow the
 * load of the disk. That a write waits for one page of a round at most is
 * for {@link LedgerHoldTest} to show, and that a round, a write and an ack
 * cost the same however many rows there are for
 * {@link SqliteLedgerGrowthTest}.
 */
class LedgerDeliveryVolumeTest {

    private static final System.Logger LOG = System.getLogger(LedgerDeliveryVolumeTest.class.getName());
    private static final int ROWS = 100_000;
    private static final int PAGE = 500;
    private static final String BINDING = "b1";

    private final LedgerFixtures.TestClock clock = new LedgerFixtures.TestClock();
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private LedgerUndeliveredTest.CountingStore store;
    private Ledger ledger;

    /** Opens the store the test runs against. */
    LedgerStore openStore() throws Exception {
        return new MemoryLedgerStore();
    }

    /** Rows recorded in each timed part. */
    int writes() {
        return 2_000;
    }

    @BeforeEach
    void open() throws Exception {
        store = new LedgerUndeliveredTest.CountingStore(openStore());
        ledger = new Ledger(store, clock, Ledger.DEFAULT_BATCH_SIZE);
    }

    @AfterEach
    void close() {
        executor.shutdownNow();
        ledger.close();
    }

    @Test
    void deliveryRoundsOverAHundredThousandDeliveredRowsReadOnlyWhatIsNew()
            throws Exception {
        seed();

        long began = System.nanoTime();
        assertThat(round()).isZero();
        Duration catchUp = Duration.ofNanos(System.nanoTime() - began);
        assertThat(store.examined).isEqualTo(ROWS);
        assertThat(store.largestPage).isEqualTo(PAGE);
        assertThat(store.listed).isZero();

        store.reset();
        began = System.nanoTime();
        assertThat(round()).isZero();
        Duration idleRound = Duration.ofNanos(System.nanoTime() - began);
        assertThat(store.examined).isZero();

        began = System.nanoTime();
        for (int i = 0; i < writes(); i++) {
            Asset row = record(ref("page", "alone-" + i));
            ledger.recordDelivery(row.getRef(), BINDING, row.getRowVersion(),
                    Optional.of(DeliveryAck.getDefaultInstance()), "");
        }
        Duration alone = Duration.ofNanos(System.nanoTime() - began);
        assertThat(round()).isZero();
        store.reset();

        Semaphore mutated = new Semaphore(0);
        AtomicBoolean recording = new AtomicBoolean(true);
        AtomicInteger delivered = new AtomicInteger();
        Runnable unwatch = ledger.watch(row -> mutated.release());
        Future<?> deliverer = executor.submit(() -> {
            while (recording.get() || delivered.get() < writes()) {
                mutated.tryAcquire(10, TimeUnit.MILLISECONDS);
                mutated.drainPermits();
                delivered.addAndGet(round());
            }
            return null;
        });
        long longest = 0;
        began = System.nanoTime();
        for (int i = 0; i < writes(); i++) {
            long before = System.nanoTime();
            record(ref("page", "together-" + i));
            longest = Math.max(longest, System.nanoTime() - before);
        }
        Duration together = Duration.ofNanos(System.nanoTime() - began);
        recording.set(false);
        deliverer.get(5, TimeUnit.MINUTES);
        unwatch.run();
        assertThat(round()).isZero();

        LOG.log(System.Logger.Level.INFO, "{0}: catch-up over {1} rows {2} ms, idle round {3} us, {4} writes with"
                + " their acks alone {5} ms, {4} writes beside delivery {6} ms (longest {7} us), rows examined {8}",
                getClass().getSimpleName(), ROWS, catchUp.toMillis(), idleRound.toNanos() / 1_000, writes(),
                alone.toMillis(), together.toMillis(), longest / 1_000, store.examined);
        assertThat(delivered.get()).isEqualTo(writes());
        assertThat(store.examined).isLessThanOrEqualTo(2 * writes());
        assertThat(store.largestPage).isLessThanOrEqualTo(PAGE);
        assertThat(store.listed).isZero();
    }

    /**
     * One round of a binding's worker: reads what is due, a page at a time, and acknowledges each row.
     *
     * @return the rows delivered
     */
    private int round() {
        int delivered = 0;
        String token = "";
        do {
            Ledger.Page page = ledger.undelivered("c1", BINDING, List.of(), 0, false, PAGE, token);
            for (Asset row : page.assets()) {
                ledger.recordDelivery(row.getRef(), BINDING, row.getRowVersion(),
                        Optional.of(DeliveryAck.getDefaultInstance()), "");
                delivered++;
            }
            token = page.nextPageToken();
        } while (!token.isEmpty());
        return delivered;
    }

    private Asset record(EntityRef ref) {
        return ledger.record(asset(ref, "1").build(), Optional.empty()).asset();
    }

    /** Stores 100,000 rows the binding has acknowledged, recorded on a ledger in memory and copied in one change. */
    private void seed() {
        List<Asset> rows = new ArrayList<>(ROWS);
        long last;
        try (Ledger source = new Ledger(clock)) {
            for (int i = 0; i < ROWS; i++) {
                Asset row = source.record(asset(ref("page", "seed-" + i), "1").build(), Optional.empty()).asset();
                rows.add(source.recordDelivery(row.getRef(), BINDING, row.getRowVersion(),
                        Optional.of(DeliveryAck.getDefaultInstance()), ""));
            }
            last = source.takePosition();
            assertThat(source.list(ListAssetsRequest.newBuilder().setPageSize(1).build()).assets()).hasSize(1);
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
}
