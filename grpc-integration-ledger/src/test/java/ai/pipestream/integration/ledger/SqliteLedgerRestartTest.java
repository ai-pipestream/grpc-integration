package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.DeliveryAck;
import ai.pipestream.integration.v1.DocumentAccession;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.HookResult;
import ai.pipestream.integration.v1.HookRun;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ScopeCursor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

import static ai.pipestream.integration.ledger.LedgerFixtures.access;
import static ai.pipestream.integration.ledger.LedgerFixtures.asset;
import static ai.pipestream.integration.ledger.LedgerFixtures.delete;
import static ai.pipestream.integration.ledger.LedgerFixtures.derived;
import static ai.pipestream.integration.ledger.LedgerFixtures.reconcile;
import static ai.pipestream.integration.ledger.LedgerFixtures.ref;
import static ai.pipestream.integration.ledger.LedgerFixtures.stored;
import static ai.pipestream.integration.ledger.LedgerFixtures.time;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What a ledger kept in SQLite holds after the process stops and starts again. */
class SqliteLedgerRestartTest {

    private static final EntityRef ACL = ref("space-acl", "S1");
    private static final EntityRef SPACE = ref("space", "S1");
    private static final EntityRef PAGE = ref("page", "1");
    private static final EntityRef OTHER = ref("page", "2");
    private static final EntityRef TEXT = ref("text", "1#0");

    @TempDir
    Path directory;

    private final LedgerFixtures.TestClock clock = new LedgerFixtures.TestClock();
    private Ledger ledger;

    @BeforeEach
    void open() throws Exception {
        ledger = Ledger.open("jdbc:sqlite:" + directory.resolve("ledger.db"), clock, Ledger.DEFAULT_BATCH_SIZE);
    }

    @AfterEach
    void close() {
        ledger.close();
    }

    private void restart() throws Exception {
        ledger.close();
        open();
    }

    private Asset record(Asset.Builder asset) {
        return ledger.record(asset.build(), Optional.empty()).asset();
    }

    private Asset row(EntityRef ref) {
        return ledger.get(ref).orElseThrow();
    }

    private List<EntityRef> due(String bindingId, boolean resolveAccess) {
        return ledger.undelivered("c1", bindingId, List.of(), 0, resolveAccess, 0, "")
                .assets().stream().map(Asset::getRef).toList();
    }

    @Test
    void rowsHistoryDeliveriesHookRunsAndTheCheckpointAreThereAgain() throws Exception {
        record(asset(ACL, "1"));
        record(asset(SPACE, "1"));
        Asset one = record(asset(PAGE, "1").setScope(SPACE).setAccess(access(ACL))
                .setObservedAt(time(100)));
        record(asset(PAGE, "2").setScope(SPACE).setObservedAt(time(200)));
        record(derived(TEXT, "t2", PAGE, "2"));
        record(asset(OTHER, "1").setScope(SPACE));
        ledger.recordDelivery(PAGE, "b1", one.getRowVersion(), Optional.of(DeliveryAck.newBuilder()
                .setAccession(DocumentAccession.newBuilder().setDocId("doc-1").setRevision(1))
                .build()), "");
        ledger.recordDelivery(OTHER, "b1", row(OTHER).getRowVersion(), Optional.empty(), "refused");
        ledger.recordHookRun(PAGE, HookRun.newBuilder().setResult(HookResult.HOOK_RESULT_COMPLETED)
                .setHookId("parse").setHookVersion("1")
                .setRevisionId("2").build(), 0);
        delete(ledger, OTHER, "run-2", "", Optional.of(time(300)));
        Checkpoint checkpoint = ledger.putCheckpoint(Checkpoint.newBuilder()
                .setConnectionId("c1").setRunId("run-1")
                .addCursors(ScopeCursor.newBuilder().setCursor("all"))
                .addCursors(ScopeCursor.newBuilder().setScope(SPACE).setCursor("s")).build(),
                ledger.takePosition()).checkpoint();
        List<Asset> rows = ledger.list(ListAssetsRequest.getDefaultInstance()).assets();
        List<Asset> history = ledger.revisions(PAGE, 0, "").assets();
        List<EntityRef> due = due("b1", false);
        long last = ledger.takePosition();

        restart();

        assertThat(ledger.list(ListAssetsRequest.getDefaultInstance()).assets()).isEqualTo(rows);
        assertThat(rows).hasSize(5);
        assertThat(ledger.revisions(PAGE, 0, "").assets()).isEqualTo(history);
        assertThat(history).extracting(Asset::getRevisionId).containsExactly("2", "1");
        assertThat(row(PAGE).getDeliveries(0).getAccession().getDocId()).isEqualTo("doc-1");
        assertThat(row(PAGE).getHookRunsList()).extracting(HookRun::getHookId)
                .containsExactly("parse");
        assertThat(row(OTHER).getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_DELETED);
        assertThat(stored(ledger)).isEqualTo(checkpoint);
        assertThat(due("b1", false)).isEqualTo(due).contains(PAGE).doesNotContain(OTHER);
        assertThat(ledger.takePosition()).isEqualTo(last + 1);
    }

    @Test
    void aPassThatBeganBeforeTheRestartReconcilesAfterIt() throws Exception {
        record(asset(SPACE, "1"));
        record(asset(ref("space", "S2"), "1"));
        long begin = ledger.takePosition();
        record(asset(SPACE, "1").setRunId("run-2"));

        restart();
        List<Ledger.Deleted> marked = reconcile(ledger, "c1", "run-2", List.of("space"),
                Optional.empty(), begin, Optional.empty());

        assertThat(marked).extracting(deleted -> deleted.asset().getRef())
                .containsExactly(ref("space", "S2"));
        assertThat(row(SPACE).getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
    }

    @Test
    void anAccessFanOutCutShortByTheRestartIsFinishedAfterIt() throws Exception {
        record(asset(ACL, "1"));
        record(asset(PAGE, "1").setAccess(access(ACL)));
        record(asset(OTHER, "1").setAccess(access(ACL)));
        record(asset(ACL, "2"));
        ledger.refreshAccess(Optional.of(ACL), "", 1, "");

        restart();
        Ledger.Refreshed rest = ledger.refreshAccess(Optional.empty(), "c1", 0, "");

        assertThat(rest.assets()).extracting(Asset::getRef).containsExactly(OTHER);
        assertThat(due("b1", true)).contains(PAGE, OTHER);
        assertThat(ledger.refreshAccess(Optional.empty(), "c1", 0, "").assets()).isEmpty();
    }

    @Test
    void aLateObservationIsStillLateAndAGuardStillStaleAfterTheRestart() throws Exception {
        record(asset(PAGE, "2").setObservedAt(time(200)));
        delete(ledger, PAGE, "run-2", "", Optional.of(time(300)));
        Asset revived = record(asset(PAGE, "3").setObservedAt(time(400)));

        restart();
        Ledger.Recorded late = ledger.record(asset(PAGE, "1").setObservedAt(time(100)).build(),
                Optional.empty());
        Ledger.HookRecorded startedBeforeTheDelete = ledger.recordHookRun(PAGE,
                HookRun.newBuilder().setResult(HookResult.HOOK_RESULT_COMPLETED)
                        .setHookId("parse").setRevisionId("3").build(), 0);

        assertThat(late.late()).isTrue();
        assertThat(row(PAGE).getRevisionId()).isEqualTo("3");
        assertThat(revived.getDeletedPosition()).isPositive();
        assertThat(startedBeforeTheDelete.recorded()).isFalse();
    }

    @Test
    void aCascadeCutShortByTheRestartIsFinishedByIt() throws Exception {
        record(asset(SPACE, "1"));
        record(asset(PAGE, "1").setScope(SPACE));
        record(derived(TEXT, "t1", PAGE, "1"));
        record(asset(OTHER, "1").setScope(SPACE));
        ledger.close();
        HoldingStore failing = new HoldingStore(
                SqliteLedgerStore.open("jdbc:sqlite:" + directory.resolve("ledger.db")));
        ledger = new Ledger(failing, clock, 1);
        failing.failAfter(2);
        assertThatThrownBy(() -> delete(ledger, SPACE, "run-2", "", Optional.of(time(300))))
                .hasMessage("the disk is full");
        assertThat(row(PAGE).getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_DELETED);
        assertThat(row(TEXT).getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
        assertThat(row(OTHER).getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);

        restart();

        assertThat(List.of(TEXT, OTHER)).allSatisfy(ref -> {
            assertThat(row(ref).getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_DELETED);
            assertThat(row(ref).getRunId()).isEqualTo("run-2");
            assertThat(row(ref).getObservedAt()).isEqualTo(time(300));
        });
    }
}
