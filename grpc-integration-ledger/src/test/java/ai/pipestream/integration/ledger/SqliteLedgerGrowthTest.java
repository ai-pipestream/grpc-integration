package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.DeliveryAck;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ListAssetsRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.sqlite.ProgressHandler;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static ai.pipestream.integration.ledger.LedgerFixtures.access;
import static ai.pipestream.integration.ledger.LedgerFixtures.asset;
import static ai.pipestream.integration.ledger.LedgerFixtures.delete;
import static ai.pipestream.integration.ledger.LedgerFixtures.derived;
import static ai.pipestream.integration.ledger.LedgerFixtures.reconcile;
import static ai.pipestream.integration.ledger.LedgerFixtures.ref;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * What SQLite does in one hold of the lock, counted in the steps of its
 * virtual machine, stays the same when the ledger holds ten times the rows.
 */
class SqliteLedgerGrowthTest {

    private static final int STEPS = 100;
    private static final int BATCH = 20;
    private static final EntityRef SPACE = ref("space", "S1");
    private static final EntityRef ACL = ref("acl", "a1");

    @TempDir
    Path directory;

    /** One call on a ledger. */
    private interface Call {
        void on(Ledger ledger);
    }

    /** A ledger with a space and pages in it, each guarded by one control and with a text derived from the first page. */
    private HoldingStore ledgerOf(int pages) throws Exception {
        Connection db = DriverManager.getConnection("jdbc:sqlite:" + directory.resolve("ledger" + pages + ".db"));
        SqliteLedgerStore sqlite = SqliteLedgerStore.over(db);
        List<Asset> rows = new ArrayList<>();
        long last;
        try (Ledger source = new Ledger(BATCH)) {
            rows.add(source.record(asset(SPACE, "1").build(), Optional.empty()).asset());
            rows.add(source.record(asset(ACL, "1").build(), Optional.empty()).asset());
            for (int i = 0; i < pages; i++) {
                rows.add(source.record(asset(page(i), "1").setScope(SPACE).setAccess(access(ACL)).build(),
                        Optional.empty()).asset());
                rows.add(source.record(derived(ref("text", "t%06d".formatted(i)), "1", page(0), "1").build(),
                        Optional.empty()).asset());
            }
            last = source.takePosition();
        }
        sqlite.atomic(() -> {
            rows.forEach(sqlite::put);
            long position;
            do {
                position = sqlite.nextPosition();
            } while (position < last);
            return null;
        });
        AtomicInteger steps = new AtomicInteger();
        ProgressHandler.setHandler(db, STEPS, new ProgressHandler() {
            @Override
            protected int progress() {
                steps.incrementAndGet();
                return 0;
            }
        });
        return new HoldingStore(sqlite, steps::get);
    }

    private static EntityRef page(int number) {
        return ref("page", "p%06d".formatted(number));
    }

    private static void deliver(Ledger ledger, EntityRef ref) {
        ledger.recordDelivery(ref, "b1", ledger.get(ref).orElseThrow().getRowVersion(),
                Optional.of(DeliveryAck.getDefaultInstance()), "");
    }

    private static ListAssetsRequest.Builder list() {
        return ListAssetsRequest.newBuilder().setPageSize(BATCH);
    }

    private static Map<String, Call> calls() {
        Map<String, Call> calls = new LinkedHashMap<>();
        Map<String, ListAssetsRequest.Builder> lists = new LinkedHashMap<>();
        lists.put("every row", list());
        lists.put("a connector", list().setConnectorId("confluence"));
        lists.put("a connection", list().setConnectionId("c1"));
        lists.put("a connector and a connection", list().setConnectorId("confluence").setConnectionId("c1"));
        lists.put("a kind", list().setConnectionId("c1").addKinds("page"));
        lists.put("three kinds", list().setConnectionId("c1").addKinds("page").addKinds("text").addKinds("space"));
        lists.put("a kind no row has", list().setConnectionId("c1").addKinds("none"));
        lists.put("a kind of any connection", list().addKinds("space"));
        lists.put("a scope", list().setScope(SPACE));
        lists.put("a scope no row has", list().setScope(ACL));
        lists.put("a control", list().setAccessControl(ACL));
        lists.put("a source", list().setDerivedFrom(page(0)));
        lists.put("a producer no row has", list().setConnectionId("c1").setProducerId("none"));
        lists.put("a status no row has", list().setConnectionId("c1").setStatus(AssetStatus.ASSET_STATUS_FAILED));
        lists.forEach((name, request) -> {
            calls.put("list by " + name, ledger -> ledger.list(request.build()));
            calls.put("list by " + name + " from a token", ledger -> ledger.list(request.clone()
                    .setPageToken(AssetIds.of(page(500))).build()));
        });
        calls.put("written", ledger -> ledger.written("", "", 0));
        calls.put("written of a connection", ledger -> ledger.written("", "c1", 0));
        calls.put("undelivered", ledger -> ledger.undelivered("c1", "b1", List.of(), 0, false, 0, ""));
        calls.put("acknowledge a delivery", ledger -> deliver(ledger, page(0)));
        calls.put("record a page", ledger -> ledger.record(asset(page(0), "2").setScope(SPACE)
                .setAccess(access(ACL)).build(), Optional.empty()));
        calls.put("undelivered with one row due", ledger -> {
            long last = ledger.get(page(0)).orElseThrow().getRowVersion();
            assertThat(ledger.undelivered("c1", "b1", List.of(), last - 1, false, 0, "").assets()).hasSize(1);
        });
        calls.put("refresh with nothing stale", ledger -> ledger.refreshAccess(Optional.of(ACL), "", 0, ""));
        calls.put("refresh of a connection with nothing stale",
                ledger -> ledger.refreshAccess(Optional.empty(), "c1", 0, ""));
        calls.put("record a control", ledger -> ledger.record(asset(ACL, "2").build(), Optional.empty()));
        calls.put("refresh", ledger -> ledger.refreshAccess(Optional.of(ACL), "", 0, ""));
        calls.put("refresh of a connection", ledger -> ledger.refreshAccess(Optional.empty(), "c1", 0, ""));
        calls.put("reconcile with every row seen", ledger -> assertThat(reconcile(ledger, "c1", "run-2",
                List.of("page", "text"), Optional.of(SPACE), 3, Optional.empty())).isEmpty());
        calls.put("delete of a page", ledger -> assertThat(delete(ledger, page(1), "run-2", "", Optional.empty()))
                .hasSize(1));
        calls.put("reconcile of a scope", ledger -> assertThat(reconcile(ledger, "c1", "run-2", List.of("page"),
                Optional.of(SPACE), ledger.takePosition(), Optional.empty())).hasSizeGreaterThan(1_000));
        return calls;
    }

    private static Map<String, Integer> mostStepsOfAHold(HoldingStore store) {
        Map<String, Integer> most = new LinkedHashMap<>();
        try (Ledger ledger = new Ledger(store, new LedgerFixtures.TestClock(), BATCH)) {
            calls().forEach((name, call) -> {
                store.reset();
                call.on(ledger);
                most.put(name, store.holds().stream().mapToInt(HoldingStore.Hold::steps).max().orElseThrow());
            });
        }
        return most;
    }

    @Test
    void theStepsOfOneHoldDoNotGrowWithTheRowsTheLedgerHolds() throws Exception {
        Map<String, Integer> few = mostStepsOfAHold(ledgerOf(1_000));
        Map<String, Integer> many = mostStepsOfAHold(ledgerOf(10_000));

        assertThat(few.values()).anyMatch(steps -> steps > 0);
        many.forEach((name, steps) -> assertThat(steps).as(name).isLessThanOrEqualTo(few.get(name) + few.get(name) / 5 + 2));
    }
}
