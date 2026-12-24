package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.HookResult;
import ai.pipestream.integration.v1.HookRun;
import ai.pipestream.integration.v1.ListHookDueRequest;
import ai.pipestream.integration.v1.WriteReceipt;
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
import static ai.pipestream.integration.ledger.LedgerFixtures.derived;
import static ai.pipestream.integration.ledger.LedgerFixtures.ref;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/** What a POST hook has still to run on is read in change_position order from the rows written since its mark. */
class LedgerHookDueTest {

    private static final EntityRef PAGE = ref("page", "1");
    private static final EntityRef OTHER = ref("page", "2");

    /** A store that counts the rows the ledger examines for a hook. */
    private static final class CountingStore extends ForwardingStore {

        private int examined;

        CountingStore(LedgerStore store) {
            super(store);
        }

        @Override
        public List<Positioned> changes(String connectionId, long changePosition, Set<String> kinds, int limit) {
            List<Positioned> page = super.changes(connectionId, changePosition, kinds, limit);
            examined += page.size();
            return page;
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

    /** Closes the ledger and opens it again over what the store kept. */
    void reopen() throws Exception {
        ledger.close();
        open();
    }

    Asset record(Asset.Builder asset) {
        return ledger.record(asset.build(), Optional.empty()).asset();
    }

    private static ListHookDueRequest.Builder parse() {
        return ListHookDueRequest.newBuilder().setConnectionId("c1").setHookId("parse").setHookVersion("1");
    }

    /** Every row due, read to the last page. */
    private List<EntityRef> due(ListHookDueRequest.Builder hook) {
        List<EntityRef> due = new ArrayList<>();
        String token = "";
        do {
            Ledger.Page page = ledger.hookDue(hook.clone().setPageToken(token).build());
            page.assets().forEach(row -> due.add(row.getRef()));
            token = page.nextPageToken();
        } while (!token.isEmpty());
        return due;
    }

    List<EntityRef> due() {
        return due(parse());
    }

    int examined() {
        return store.examined;
    }

    void ran(Asset row, HookResult result) {
        assertThat(ledger.recordHookRun(row.getRef(), HookRun.newBuilder().setHookId("parse").setHookVersion("1")
                .setRevisionId(row.getRevisionId()).setContentRevisionId(row.getContentRevisionId())
                .setResult(result).build(), row.getDeletedPosition()).recorded()).isTrue();
    }

    private long mark() {
        return store.atomic(() -> store.mark("hook:parse", "c1")).position();
    }

    @Test
    void theLiveRowsAConnectorWroteAreDueInTheOrderTheyChanged() {
        record(asset(OTHER, "1"));
        Asset page = record(asset(PAGE, "1"));
        record(derived(ref("text", "1/text"), "d1", PAGE, "1"));
        record(asset(ref("user", "u1"), "1"));
        record(asset(ref("c2", "page", "9"), "1"));
        record(asset(ref("page", "gone"), "1"));
        delete(ledger, ref("page", "gone"), "run-2", "", Optional.empty());
        record(asset(OTHER, "2"));

        assertThat(due()).containsExactly(PAGE, ref("user", "u1"), OTHER);
        assertThat(due(parse().addKinds("page"))).containsExactly(PAGE, OTHER);
        assertThat(due(parse().addKinds("page").setAfterPosition(page.getChangePosition()))).containsExactly(OTHER);
    }

    @Test
    void aRowIsDueUntilTheHookEndedOnItsRevisionHoweverItEnded() {
        for (HookResult result : List.of(HookResult.HOOK_RESULT_COMPLETED, HookResult.HOOK_RESULT_FAILED,
                HookResult.HOOK_RESULT_TIMED_OUT)) {
            Asset page = record(asset(PAGE, result.name()));
            assertThat(due()).containsExactly(PAGE);

            ran(page, result);

            assertThat(due()).isEmpty();
            assertThat(due(parse().setHookId("ocr"))).containsExactly(PAGE);
            assertThat(due(parse().setHookVersion("2"))).containsExactly(PAGE);
            assertThat(mark()).isZero();
            assertThat(due()).isEmpty();
            assertThat(mark()).isEqualTo(page.getChangePosition());
        }
    }

    @Test
    void aRevisionTheRowReturnsToAndARowThatCameBackAreDueAgain() {
        ran(record(asset(PAGE, "1")), HookResult.HOOK_RESULT_COMPLETED);
        ran(record(asset(PAGE, "2")), HookResult.HOOK_RESULT_COMPLETED);
        Asset back = record(asset(PAGE, "1"));
        assertThat(due()).containsExactly(PAGE);
        ran(back, HookResult.HOOK_RESULT_COMPLETED);
        assertThat(due()).isEmpty();

        delete(ledger, PAGE, "run-2", "", Optional.empty());
        assertThat(due()).isEmpty();
        record(asset(PAGE, "1"));
        assertThat(due()).containsExactly(PAGE);
    }

    @Test
    void aReplayAndAnAccessRefreshMakeNoRowDue() {
        EntityRef acl = ref("space-acl", "S1");
        ran(record(asset(acl, "1")), HookResult.HOOK_RESULT_COMPLETED);
        ran(record(asset(PAGE, "1").setAccess(access(acl))), HookResult.HOOK_RESULT_COMPLETED);
        assertThat(due()).isEmpty();
        store.examined = 0;

        record(asset(PAGE, "1").setAccess(access(acl)));
        ledger.refreshAccess(Optional.of(acl), "", 0, "");

        assertThat(due()).isEmpty();
        assertThat(store.examined).isZero();
    }

    @Test
    void aContentKeyedHookIsDueOnlyWhenTheContentRevisionChanged() {
        ListHookDueRequest.Builder keyed = parse().setContentKeyed(true);
        ran(record(asset(PAGE, "1").setContentRevisionId("c1")), HookResult.HOOK_RESULT_COMPLETED);
        record(asset(PAGE, "2").setContentRevisionId("c1"));

        assertThat(due(keyed)).isEmpty();
        assertThat(due(parse())).containsExactly(PAGE);

        Asset changed = record(asset(PAGE, "3").setContentRevisionId("c2"));
        assertThat(due(keyed)).containsExactly(PAGE);
        ran(changed, HookResult.HOOK_RESULT_COMPLETED);
        assertThat(due(keyed)).isEmpty();
        record(asset(PAGE, "4"));
        assertThat(due(keyed)).containsExactly(PAGE);
    }

    @Test
    void anEchoOfThePlatformsOwnWriteIsDueOnlyWhenAParsePublishedBindingWroteIt() {
        ledger.recordWriteReceipt(WriteReceipt.newBuilder().setEntity(PAGE).setRevisionId("7").build(), "publish");
        assertThat(due()).isEmpty();

        assertThat(record(asset(PAGE, "7")).getSelfWrite()).isTrue();

        assertThat(due()).isEmpty();
        assertThat(due(parse().addParsePublishedBindingIds("other"))).isEmpty();
        assertThat(due(parse().addParsePublishedBindingIds("publish"))).containsExactly(PAGE);
        record(asset(PAGE, "8"));
        assertThat(due()).containsExactly(PAGE);
    }

    @Test
    void onceNothingIsDueAReadExaminesOnlyTheRowsWrittenSinceAndAPageABoundedNumber() {
        for (int i = 0; i < 7; i++) {
            ran(record(asset(ref("page", "p" + i), "1")), HookResult.HOOK_RESULT_COMPLETED);
        }
        Ledger.Page first = ledger.hookDue(parse().setPageSize(3).build());
        assertThat(first.assets()).isEmpty();
        assertThat(first.nextPageToken()).isNotEmpty();
        assertThat(store.examined).isEqualTo(3);

        assertThat(due()).isEmpty();
        store.examined = 0;
        assertThat(due()).isEmpty();
        assertThat(store.examined).isZero();
        Asset fresh = record(asset(PAGE, "1"));
        assertThat(due()).containsExactly(fresh.getRef());
        assertThat(store.examined).isEqualTo(1);
    }

    @Test
    void theRequestNeedsAConnectionAHookAndATokenTheLedgerReturned() {
        for (ListHookDueRequest.Builder bad : List.of(parse().clearConnectionId(), parse().clearHookId(),
                parse().setAfterPosition(-1), parse().setPageToken("page:1"), parse().setPageToken("-4"))) {
            assertThat(catchThrowableOfType(StatusRuntimeException.class, () -> ledger.hookDue(bad.build()))
                    .getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        }
    }
}
