package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.DeliveryAck;
import ai.pipestream.integration.v1.EntityRef;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static ai.pipestream.integration.ledger.LedgerFixtures.access;
import static ai.pipestream.integration.ledger.LedgerFixtures.asset;
import static ai.pipestream.integration.ledger.LedgerFixtures.delete;
import static ai.pipestream.integration.ledger.LedgerFixtures.ref;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/** What a binding has still to receive is read in row_version order from the rows written since its delivery mark. */
class LedgerUndeliveredTest {

    private static final EntityRef ACL = ref("space-acl", "S1");

    /** A store that counts the rows the ledger examines for delivery and those it lists. */
    static final class CountingStore extends ForwardingStore {

        /** Entries read in row_version order since the last reset. */
        int examined;
        /** The most entries one read in row_version order returned. */
        int largestPage;
        /** Rows read in asset_id order since the last reset. */
        int listed;

        CountingStore(LedgerStore store) {
            super(store);
        }

        @Override
        public List<Positioned> versions(String connectionId, long rowVersion, Set<String> kinds, int limit) {
            List<Positioned> page = super.versions(connectionId, rowVersion, kinds, limit);
            examined += page.size();
            largestPage = Math.max(largestPage, page.size());
            return page;
        }

        @Override
        public List<Listed> after(String assetId, ai.pipestream.integration.v1.ListAssetsRequest filter, int limit) {
            List<Listed> page = super.after(assetId, filter, limit);
            listed += page.size();
            return page;
        }

        void reset() {
            examined = 0;
            largestPage = 0;
            listed = 0;
        }
    }

    private final LedgerFixtures.TestClock clock = new LedgerFixtures.TestClock();
    private CountingStore store;
    private Ledger ledger;

    /** Opens the store the tests run against; a second call opens what the first one stored, when it is kept. */
    LedgerStore openStore() throws Exception {
        return new MemoryLedgerStore();
    }

    @BeforeEach
    void open() throws Exception {
        store = new CountingStore(openStore());
        ledger = new Ledger(store, clock, Ledger.DEFAULT_BATCH_SIZE);
    }

    @AfterEach
    void close() {
        ledger.close();
    }

    private Asset record(Asset.Builder asset) {
        return ledger.record(asset.build(), Optional.empty()).asset();
    }

    private void acked(Asset row, String bindingId) {
        ledger.recordDelivery(row.getRef(), bindingId, row.getRowVersion(),
                Optional.of(DeliveryAck.getDefaultInstance()), "");
    }

    /** Every due row of connection c1 for a binding of every kind, read to the last page. */
    private List<EntityRef> due(String bindingId) {
        return due(bindingId, List.of(), 0, false);
    }

    private List<EntityRef> due(String bindingId, List<String> kinds, long afterPosition, boolean resolveAccess) {
        List<EntityRef> due = new ArrayList<>();
        String token = "";
        do {
            Ledger.Page page = ledger.undelivered("c1", bindingId, kinds, afterPosition, resolveAccess, 0, token);
            page.assets().forEach(row -> due.add(row.getRef()));
            token = page.nextPageToken();
        } while (!token.isEmpty());
        return due;
    }

    private long mark(String bindingId) {
        return store.atomic(() -> store.mark("binding:" + bindingId, "c1")).position();
    }

    @Test
    void dueRowsComeOldestRowVersionFirstAndOnlyThoseOfTheConnection() {
        record(asset(ref("page", "9"), "1"));
        record(asset(ref("c2", "page", "5"), "1"));
        record(asset(ref("attachment", "1"), "1"));
        record(asset(ref("page", "1"), "1"));
        record(asset(ref("page", "9"), "2"));

        assertThat(due("b1")).containsExactly(ref("attachment", "1"), ref("page", "1"), ref("page", "9"));
        assertThat(due("b1", List.of("page"), 0, false)).containsExactly(ref("page", "1"), ref("page", "9"));
        assertThat(store.listed).isZero();
    }

    @Test
    void aRowIsDueWhenWrittenNotDueOnceDeliveredAndDueAgainWhenItChanges() {
        Asset one = record(asset(ref("page", "1"), "1"));
        Asset two = record(asset(ref("page", "2"), "1"));
        assertThat(due("b1")).containsExactly(one.getRef(), two.getRef());
        assertThat(mark("b1")).isZero();

        acked(one, "b1");
        assertThat(due("b1")).containsExactly(two.getRef());
        assertThat(mark("b1")).isEqualTo(one.getRowVersion());

        acked(two, "b1");
        assertThat(due("b1")).isEmpty();
        assertThat(mark("b1")).isEqualTo(two.getRowVersion());

        Asset changed = record(asset(ref("page", "1"), "2"));
        assertThat(due("b1")).containsExactly(one.getRef());
        ledger.recordDelivery(one.getRef(), "b1", changed.getRowVersion(), Optional.empty(), "refused");
        assertThat(due("b1")).isEmpty();
        assertThat(mark("b1")).isEqualTo(changed.getRowVersion());
    }

    @Test
    void aDeleteIsDueForABindingThatReceivedTheRowAndPassedOverForOneThatDidNot() {
        Asset one = record(asset(ref("page", "1"), "1"));
        acked(one, "b1");
        assertThat(due("b1")).isEmpty();

        Asset deleted = delete(ledger, one.getRef(), "run-2", "", Optional.empty()).get(0).asset();

        assertThat(due("b1")).containsExactly(one.getRef());
        assertThat(due("b2")).isEmpty();
        assertThat(mark("b2")).isEqualTo(deleted.getRowVersion());
        acked(deleted, "b1");
        assertThat(due("b1")).isEmpty();
        assertThat(mark("b1")).isEqualTo(deleted.getRowVersion());
    }

    @Test
    void onceNothingIsDueAReadExaminesOnlyTheRowsWrittenSince() {
        List<Asset> rows = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            rows.add(record(asset(ref("page", "p" + i), "1")));
        }
        assertThat(due("b1")).hasSize(40);
        rows.forEach(row -> acked(row, "b1"));
        assertThat(due("b1")).isEmpty();
        store.reset();

        assertThat(due("b1")).isEmpty();
        assertThat(store.examined).isZero();

        Asset fresh = record(asset(ref("page", "new"), "1"));
        record(asset(ref("c2", "page", "other"), "1"));
        assertThat(due("b1")).containsExactly(fresh.getRef());
        assertThat(store.examined).isEqualTo(1);
        assertThat(store.listed).isZero();
    }

    @Test
    void aPageExaminesABoundedNumberOfRowsAndMayBeEmptyBeforeTheLast() {
        List<Asset> rows = new ArrayList<>();
        for (int i = 0; i < 7; i++) {
            rows.add(record(asset(ref("page", "p" + i), "1")));
        }
        rows.subList(0, 6).forEach(row -> acked(row, "b1"));

        Ledger.Page first = ledger.undelivered("c1", "b1", List.of(), 0, false, 3, "");
        Ledger.Page second = ledger.undelivered("c1", "b1", List.of(), 0, false, 3, first.nextPageToken());
        Ledger.Page third = ledger.undelivered("c1", "b1", List.of(), 0, false, 3, second.nextPageToken());

        assertThat(first.assets()).isEmpty();
        assertThat(first.nextPageToken()).isNotEmpty();
        assertThat(second.assets()).isEmpty();
        assertThat(second.nextPageToken()).isNotEmpty();
        assertThat(third.assets()).containsExactly(rows.get(6));
        assertThat(third.nextPageToken()).isEmpty();
        assertThat(store.largestPage).isEqualTo(3);
        assertThat(mark("b1")).isEqualTo(rows.get(5).getRowVersion());
    }

    @Test
    void theMarkStopsBeforeTheFirstDueRowSoALaterReadFindsItAgain() {
        Asset one = record(asset(ref("page", "1"), "1"));
        Asset two = record(asset(ref("page", "2"), "1"));
        Asset three = record(asset(ref("page", "3"), "1"));
        acked(one, "b1");
        acked(three, "b1");

        assertThat(due("b1")).containsExactly(two.getRef());
        assertThat(mark("b1")).isEqualTo(one.getRowVersion());
        assertThat(due("b1")).containsExactly(two.getRef());
    }

    @Test
    void rowsOfKindsTheBindingDoesNotTakeAreNotReadAndDoNotHoldTheMark() {
        Asset page = record(asset(ref("page", "1"), "1"));
        Asset user = record(asset(ref("user", "u1"), "1"));
        acked(page, "b1");

        assertThat(due("b1", List.of("page"), 0, false)).isEmpty();
        assertThat(store.atomic(() -> store.mark("binding:b1", "c1")).position()).isEqualTo(user.getRowVersion());
        assertThat(store.atomic(() -> store.versions("c1", 0, Set.of("page"), 10)))
                .extracting(LedgerStore.Positioned::row).containsExactly(ledger.get(page.getRef()).orElseThrow(), null);
    }

    @Test
    void aBindingThatTakesMoreKindsOrStartsEarlierGetsTheRowsItsMarkHadPassed() {
        Asset page = record(asset(ref("page", "1"), "1"));
        Asset user = record(asset(ref("user", "u1"), "1"));
        long start = ledger.takePosition();
        Asset later = record(asset(ref("page", "2"), "1"));
        acked(later, "b1");
        assertThat(due("b1", List.of("page"), start, false)).isEmpty();
        assertThat(mark("b1")).isEqualTo(later.getRowVersion());

        assertThat(due("b1", List.of("page"), 0, false)).containsExactly(page.getRef());
        assertThat(due("b1", List.of("page", "user"), 0, false)).containsExactly(page.getRef(), user.getRef());
        assertThat(due("b1", List.of("user", "page"), 0, false)).containsExactly(page.getRef(), user.getRef());
        assertThat(due("b1", List.of("page"), start, false)).isEmpty();
    }

    @Test
    void anAccessRefreshIsExaminedAndDueOnlyForABindingThatResolvesAccess() {
        record(asset(ACL, "1"));
        Asset page = record(asset(ref("page", "1"), "1").setAccess(access(ACL)));
        Asset acl = record(asset(ACL, "2"));
        for (String binding : List.of("plain", "resolving")) {
            acked(page, binding);
            acked(acl, binding);
        }
        assertThat(due("plain")).isEmpty();
        assertThat(due("resolving", List.of(), 0, true)).isEmpty();

        Asset refreshed = ledger.refreshAccess(Optional.of(ACL), "", 0, "").assets().get(0);

        assertThat(due("plain")).isEmpty();
        assertThat(mark("plain")).isEqualTo(refreshed.getRowVersion());
        assertThat(due("resolving", List.of(), 0, true)).containsExactly(page.getRef());
    }

    @Test
    void aRowThatHoldsOnlyAWriteReceiptIsNeverDue() {
        ledger.recordWriteReceipt(ai.pipestream.integration.v1.WriteReceipt.newBuilder()
                .setEntity(ref("page", "written")).setRevisionId("7").build(), "b1");

        assertThat(due("b1")).isEmpty();
        assertThat(store.examined).isZero();
    }

    @Test
    void theRequestNeedsAConnectionABindingAndATokenTheLedgerReturned() {
        assertThat(code(() -> ledger.undelivered("", "b1", List.of(), 0, false, 0, "")))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(code(() -> ledger.undelivered("c1", "", List.of(), 0, false, 0, "")))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(code(() -> ledger.undelivered("c1", "b1", List.of(), -1, false, 0, "")))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(code(() -> ledger.undelivered("c1", "b1", List.of(), 0, false, 0, "page:1")))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(code(() -> ledger.undelivered("c1", "b1", List.of(), 0, false, 0, "-4")))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    private static Status.Code code(Runnable call) {
        return catchThrowableOfType(StatusRuntimeException.class, call::run).getStatus().getCode();
    }

    /** The counting store, for subclasses that open the ledger again. */
    CountingStore store() {
        return store;
    }

    /** Closes the ledger and opens it again over what the store kept. */
    void reopen() throws Exception {
        ledger.close();
        open();
    }

    /** Records one row, for subclasses. */
    Asset recorded(EntityRef ref, String revisionId) {
        return record(asset(ref, revisionId));
    }

    /** Acknowledges one row, for subclasses. */
    void delivered(Asset row, String bindingId) {
        acked(row, bindingId);
    }

    /** The due rows of a binding of every kind, for subclasses. */
    List<EntityRef> dueFor(String bindingId) {
        return due(bindingId);
    }
}
