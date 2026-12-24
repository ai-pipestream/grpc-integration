package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetPhase;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.HookResult;
import ai.pipestream.integration.v1.HookRun;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ScopeCursor;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.InstantSource;
import java.util.List;
import java.util.Optional;

import static ai.pipestream.integration.ledger.LedgerFixtures.asset;
import static ai.pipestream.integration.ledger.LedgerFixtures.delete;
import static ai.pipestream.integration.ledger.LedgerFixtures.derived;
import static ai.pipestream.integration.ledger.LedgerFixtures.reconcile;
import static ai.pipestream.integration.ledger.LedgerFixtures.ref;
import static ai.pipestream.integration.ledger.LedgerFixtures.stored;
import static ai.pipestream.integration.ledger.LedgerFixtures.time;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/** DeleteAsset, Reconcile, ReconcileScope and the checkpoint. */
class LedgerDeleteTest {

    private static final EntityRef SITE = ref("site", "s1");
    private static final EntityRef DRIVE = ref("drive", "d1");
    private static final EntityRef ITEM = ref("item", "i1");
    private static final EntityRef TEXT = ref("text", "i1#0");
    private static final EntityRef OTHER_SITE = ref("site", "s2");
    private static final EntityRef OTHER_DRIVE = ref("drive", "d2");

    private final LedgerFixtures.TestClock clock = new LedgerFixtures.TestClock();
    private Ledger ledger;

    /** Opens the ledger the tests run against. */
    Ledger open(InstantSource clock) throws Exception {
        return new Ledger(clock);
    }

    @BeforeEach
    void openLedger() throws Exception {
        ledger = open(clock);
    }

    @AfterEach
    void closeLedger() {
        ledger.close();
    }

    private Asset record(Asset.Builder asset) {
        return ledger.record(asset.build(), Optional.empty()).asset();
    }

    private Asset row(EntityRef ref) {
        return ledger.get(ref).orElseThrow();
    }

    private static ScopeCursor cursor(EntityRef scope, String value) {
        ScopeCursor.Builder cursor = ScopeCursor.newBuilder().setCursor(value);
        if (scope != null) {
            cursor.setScope(scope);
        }
        return cursor.build();
    }

    /** The cursor with the time its scope was last swept in full. */
    private static ScopeCursor swept(ScopeCursor cursor, long seconds) {
        return cursor.toBuilder().setFullSweepAt(time(seconds)).build();
    }

    private static Checkpoint checkpoint(String runId, ScopeCursor... cursors) {
        return Checkpoint.newBuilder().setConnectionId("c1").setRunId(runId)
                .addAllCursors(List.of(cursors)).build();
    }

    /** A site with a drive, an item in it and a text derived from the item; a second site with a drive. */
    private void recordTree() {
        record(asset(SITE, "1").setObservedAt(time(100)));
        record(asset(DRIVE, "1").setScope(SITE).setObservedAt(time(100)));
        record(asset(ITEM, "1").setScope(DRIVE).setCursor("item-cursor").setObservedAt(time(100)));
        record(derived(TEXT, "t1", ITEM, "1"));
        record(asset(OTHER_SITE, "1"));
        record(asset(OTHER_DRIVE, "1").setScope(OTHER_SITE));
    }

    @Test
    void rowsAreListedByTheEntityTheyDeriveFromAndByTheirProducer() {
        recordTree();
        EntityRef summary = ref("summary", "i1#s");
        record(derived(summary, "s1", ITEM, "1").setLineage(LedgerFixtures.derived(summary, "s1", ITEM, "1")
                .getLineage().toBuilder().setProducerId("summarize")));
        EntityRef otherText = ref("text", "d1#0");
        record(derived(otherText, "t1", DRIVE, "1"));

        assertThat(ledger.list(ListAssetsRequest.newBuilder().setDerivedFrom(ITEM).build()).assets())
                .extracting(Asset::getRef).containsExactly(summary, TEXT);
        assertThat(ledger.list(ListAssetsRequest.newBuilder().setDerivedFrom(ITEM).setProducerId("parse").build())
                .assets()).extracting(Asset::getRef).containsExactly(TEXT);
        assertThat(ledger.list(ListAssetsRequest.newBuilder().setProducerId("parse").build()).assets())
                .extracting(Asset::getRef).containsExactly(otherText, TEXT);
        StatusRuntimeException partial = catchThrowableOfType(StatusRuntimeException.class,
                () -> ledger.list(ListAssetsRequest.newBuilder()
                        .setDerivedFrom(ITEM.toBuilder().clearNativeId()).build()));
        assertThat(partial.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    // ---- DeleteAsset -----------------------------------------------------------

    @Test
    void aDeleteMarksTheRowWithNewPositionsAndEmptiesItsHookRuns() {
        Asset live = record(asset(SITE, "1").setCursor("old"));
        ledger.recordHookRun(SITE, HookRun.newBuilder().setResult(HookResult.HOOK_RESULT_COMPLETED)
                .setHookId("h").setRevisionId("1").build(), 0);

        List<Ledger.Deleted> marked = delete(ledger, SITE, "run-2", "new", Optional.empty());

        assertThat(marked).hasSize(1);
        Asset deleted = marked.get(0).asset();
        assertThat(marked.get(0).cascaded()).isFalse();
        assertThat(deleted.getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_DELETED);
        assertThat(deleted.getPhase()).isEqualTo(AssetPhase.ASSET_PHASE_DELETE);
        assertThat(deleted.hasDeletedAt()).isTrue();
        assertThat(deleted.getRowVersion()).isGreaterThan(live.getRowVersion());
        assertThat(deleted.getChangePosition()).isEqualTo(deleted.getRowVersion());
        assertThat(deleted.getDeletedPosition()).isEqualTo(deleted.getRowVersion());
        assertThat(deleted.getHookRunsList()).isEmpty();
        assertThat(deleted.getRunId()).isEqualTo("run-2");
        assertThat(deleted.getCursor()).isEqualTo("new");
        assertThat(deleted.getRevisionId()).isEqualTo("1");
        assertThat(row(SITE)).isEqualTo(deleted);
        assertThat(ledger.revisions(SITE, 0, "").assets().get(0)).isEqualTo(deleted);
    }

    @Test
    void aDeleteCascadesByScopeAndByLineageAllTheWayDown() {
        recordTree();

        List<Ledger.Deleted> marked = delete(ledger, SITE, "run-2", "", Optional.of(time(500)));

        assertThat(marked).extracting(deleted -> deleted.asset().getRef())
                .containsExactly(SITE, DRIVE, ITEM, TEXT);
        assertThat(marked).extracting(Ledger.Deleted::cascaded)
                .containsExactly(false, true, true, true);
        assertThat(marked).extracting(deleted -> deleted.asset().getStatus())
                .containsOnly(AssetStatus.ASSET_STATUS_DELETED);
        assertThat(marked).extracting(deleted -> deleted.asset().getDeletedPosition())
                .isSorted()
                .doesNotHaveDuplicates();
        assertThat(marked).allSatisfy(deleted -> {
            assertThat(deleted.asset().getRowVersion()).isEqualTo(deleted.asset().getDeletedPosition());
            assertThat(deleted.asset().getRunId()).isEqualTo("run-2");
        });
        assertThat(row(ITEM).getCursor()).isEqualTo("item-cursor");
        assertThat(row(OTHER_SITE).getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
        assertThat(row(OTHER_DRIVE).getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
    }

    @Test
    void aDeleteMovesObservedAtOfEveryRowItMarksSoAnOlderFrameOfAChildIsLate() {
        recordTree();

        delete(ledger, SITE, "run-2", "", Optional.of(time(500)));
        Ledger.Recorded older = ledger.record(
                asset(ITEM, "2").setScope(DRIVE).setObservedAt(time(400)).build(), Optional.empty());

        assertThat(List.of(row(SITE), row(DRIVE), row(ITEM), row(TEXT)))
                .extracting(Asset::getObservedAt)
                .containsOnly(time(500));
        assertThat(older.late()).isTrue();
        assertThat(row(ITEM).getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_DELETED);
    }

    @Test
    void aDeleteWithNoObservedAtLeavesObservedAtAsItIs() {
        recordTree();

        delete(ledger, SITE, "run-2", "", Optional.empty());

        assertThat(row(SITE).getObservedAt()).isEqualTo(time(100));
        assertThat(row(TEXT).hasObservedAt()).isFalse();
    }

    @Test
    void aCascadeFromAScopeRemovesItsCursorFromTheCheckpoint() {
        recordTree();
        ledger.putCheckpoint(checkpoint("run-1", cursor(null, "all"), cursor(SITE, "s"),
                cursor(DRIVE, "d"), cursor(OTHER_DRIVE, "d2")), ledger.takePosition());

        delete(ledger, SITE, "run-2", "", Optional.empty());

        assertThat(stored(ledger).getCursorsList())
                .containsExactly(cursor(null, "all"), cursor(OTHER_DRIVE, "d2"));
    }

    @Test
    void aDeleteOlderThanTheRowIsLateAndMarksNothing() {
        Asset live = record(asset(SITE, "1").setObservedAt(time(100)));

        List<Ledger.Deleted> marked = delete(ledger, SITE, "run-2", "", Optional.of(time(50)));

        assertThat(marked).isEmpty();
        assertThat(row(SITE)).isEqualTo(live);
    }

    @Test
    void aDeleteOfADeletedRowMarksNothingAndKeepsTheLaterObservedAt() {
        record(asset(SITE, "1").setObservedAt(time(100)));
        Asset deleted = delete(ledger, SITE, "run-2", "", Optional.of(time(200))).get(0).asset();

        List<Ledger.Deleted> again = delete(ledger, SITE, "run-3", "", Optional.of(time(300)));

        assertThat(again).isEmpty();
        assertThat(row(SITE)).isEqualTo(deleted.toBuilder().setObservedAt(time(300)).build());
    }

    @Test
    void aDatedDeleteOfAnUnknownEntityLeavesARowThatMakesOlderObservationsLate() {

        List<Ledger.Deleted> marked = delete(ledger, SITE, "run-2", "", Optional.of(time(200)));
        Ledger.Recorded older = ledger.record(asset(SITE, "1").setObservedAt(time(100)).build(),
                Optional.empty());

        assertThat(marked).isEmpty();
        assertThat(older.late()).isTrue();
        Asset row = row(SITE);
        assertThat(row.getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_DELETED);
        assertThat(row.getRevisionId()).isEmpty();
        assertThat(row.getObservedAt()).isEqualTo(time(200));
        assertThat(ledger.undelivered(SITE.getConnectionId(), "b", List.of(), 0, false, 0, "").assets())
                .isEmpty();
        Ledger.Written written = ledger.written("", "", 0);
        assertThat(written.rows()).isEmpty();
        assertThat(written.reached()).isEqualTo(row.getRowVersion());
    }

    @Test
    void anObservationNewerThanADatedDeleteOfAnUnknownEntityCreatesTheRow() {
        delete(ledger, SITE, "run-2", "", Optional.of(time(200)));

        Ledger.Recorded newer = ledger.record(asset(SITE, "1").setObservedAt(time(300)).build(),
                Optional.empty());

        assertThat(newer.written()).isTrue();
        assertThat(newer.asset().getPhase()).isEqualTo(AssetPhase.ASSET_PHASE_INITIAL);
        assertThat(newer.asset().getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
        assertThat(newer.asset().hasFirstSeenAt()).isTrue();
    }

    @Test
    void anUndatedDeleteOfAnUnknownEntityStoresNothing() {
        assertThat(delete(ledger, SITE, "run-2", "", Optional.empty())).isEmpty();
        assertThat(ledger.get(SITE)).isEmpty();
    }

    // ---- Reconcile -------------------------------------------------------------

    @Test
    void reconcileDeletesTheUnscopedRowsOfTheListedKindsNoRunHasSeenSinceThePassBegan() {
        recordTree();
        record(asset(ref("user", "u1"), "1"));
        record(asset(ref("c2", "site", "s9"), "1"));
        long begin = ledger.takePosition();
        record(asset(OTHER_SITE, "1").setRunId("run-2"));

        List<Ledger.Deleted> marked = reconcile(ledger, "c1", "run-2", List.of("site"),
                Optional.empty(), begin, Optional.of(time(900)));

        assertThat(marked).extracting(deleted -> deleted.asset().getRef())
                .containsExactly(SITE, DRIVE, ITEM, TEXT);
        assertThat(marked).extracting(Ledger.Deleted::cascaded)
                .containsExactly(false, true, true, true);
        assertThat(marked.get(0).asset().getRunId()).isEqualTo("run-2");
        assertThat(marked.get(0).asset().getObservedAt()).isEqualTo(time(900));
        assertThat(row(OTHER_SITE).getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
        assertThat(row(OTHER_DRIVE).getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
        assertThat(row(ref("user", "u1")).getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
        assertThat(row(ref("c2", "site", "s9")).getStatus())
                .isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
    }

    @Test
    void reconcileLeavesRowsARunMarkedSeenOrRecordedSinceThePassBegan() {
        record(asset(SITE, "1"));
        record(asset(OTHER_SITE, "1"));
        long begin = ledger.takePosition();
        ledger.markSeen(SITE, "run-2");
        record(asset(ref("site", "s3"), "1"));

        List<Ledger.Deleted> marked = reconcile(ledger, "c1", "run-2", List.of("site"),
                Optional.empty(), begin, Optional.empty());

        assertThat(marked).extracting(deleted -> deleted.asset().getRef()).containsExactly(OTHER_SITE);
    }

    @Test
    void reconcileNeverTouchesScopedOrDerivedRowsDirectly() {
        recordTree();
        long begin = ledger.takePosition();
        record(asset(SITE, "1"));
        record(asset(OTHER_SITE, "1"));

        List<Ledger.Deleted> marked = reconcile(ledger, "c1", "run-2",
                List.of("site", "drive", "item", "text"), Optional.empty(), begin, Optional.empty());

        assertThat(marked).isEmpty();
        assertThat(row(DRIVE).getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
        assertThat(row(TEXT).getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
    }

    @Test
    void reconcileRefusesARequestWithNoConnectionKindsOrBeginPosition() {
        assertThat(reconcileStatus("", List.of("site"), 1)).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(reconcileStatus("c1", List.of(), 1)).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(reconcileStatus("c1", List.of("site"), 0)).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    private Status.Code reconcileStatus(String connectionId, List<String> kinds, long begin) {
        return catchThrowableOfType(StatusRuntimeException.class,
                () -> reconcile(ledger, connectionId, "run-2", kinds, Optional.empty(), begin,
                        Optional.empty())).getStatus().getCode();
    }

    // ---- ReconcileScope --------------------------------------------------------

    @Test
    void reconcileScopeDeletesOnlyTheUnseenRowsOfThatScope() {
        EntityRef seen = ref("item", "seen");
        EntityRef elsewhere = ref("item", "elsewhere");
        EntityRef unscoped = ref("item", "unscoped");
        recordTree();
        record(asset(seen, "1").setScope(DRIVE));
        record(asset(elsewhere, "1").setScope(OTHER_DRIVE));
        record(asset(unscoped, "1"));
        long begin = ledger.takePosition();
        record(asset(seen, "1").setScope(DRIVE));
        Timestamp sweepStart = time(900);

        List<Ledger.Deleted> marked = reconcile(ledger, "c1", "run-2", List.of("item"),
                Optional.of(DRIVE), begin, Optional.of(sweepStart));

        assertThat(marked).extracting(deleted -> deleted.asset().getRef())
                .containsExactly(ITEM, TEXT);
        assertThat(marked).extracting(Ledger.Deleted::cascaded).containsExactly(false, true);
        assertThat(row(ITEM).getObservedAt()).isEqualTo(sweepStart);
        assertThat(List.of(row(seen), row(elsewhere), row(unscoped), row(DRIVE)))
                .extracting(Asset::getStatus)
                .containsOnly(AssetStatus.ASSET_STATUS_PENDING);
    }

    // ---- checkpoint ------------------------------------------------------------

    @Test
    void aConnectionWithNoCheckpointReadsAsOneWithNoCursors() {
        assertThat(stored(ledger))
                .isEqualTo(Checkpoint.newBuilder().setConnectionId("c1").build());
    }

    @Test
    void aCheckpointIsMergedByScope() {
        recordTree();
        long begin = ledger.takePosition();
        ledger.putCheckpoint(checkpoint("run-1", cursor(null, "all-1"), cursor(DRIVE, "d-1"),
                cursor(OTHER_DRIVE, "d2-1")), begin);

        Ledger.Merged merged = ledger.putCheckpoint(
                checkpoint("run-2", cursor(DRIVE, "d-2"), cursor(null, "all-2")), begin);

        assertThat(merged.skippedScopes()).isEmpty();
        assertThat(merged.checkpoint().getRunId()).isEqualTo("run-2");
        assertThat(merged.checkpoint().hasUpdatedAt()).isTrue();
        assertThat(merged.checkpoint().getCursorsList()).containsExactly(cursor(null, "all-2"), cursor(DRIVE, "d-2"));
        assertThat(stored(ledger)).isEqualTo(merged.checkpoint().toBuilder().clearCursors().addAllCursors(List.of(
                cursor(null, "all-2"), cursor(DRIVE, "d-2"), cursor(OTHER_DRIVE, "d2-1"))).build());
    }

    @Test
    void aCursorWithoutAFullSweepTimeKeepsTheOneStoredForItsScope() {
        recordTree();
        long begin = ledger.takePosition();
        ledger.putCheckpoint(checkpoint("run-1", swept(cursor(null, "all-1"), 10), swept(cursor(DRIVE, "d-1"), 20),
                cursor(OTHER_DRIVE, "d2-1")), begin);

        Ledger.Merged merged = ledger.putCheckpoint(checkpoint("run-2", cursor(null, "all-2"),
                cursor(DRIVE, "d-2"), cursor(OTHER_DRIVE, "d2-2")), begin);

        assertThat(merged.checkpoint().getCursorsList()).containsExactly(swept(cursor(null, "all-2"), 10),
                swept(cursor(DRIVE, "d-2"), 20), cursor(OTHER_DRIVE, "d2-2"));
        assertThat(stored(ledger)).isEqualTo(merged.checkpoint());
    }

    @Test
    void aCursorWithAFullSweepTimeReplacesTheOneStoredForItsScope() {
        recordTree();
        long begin = ledger.takePosition();
        ledger.putCheckpoint(checkpoint("run-1", swept(cursor(DRIVE, "d-1"), 20)), begin);

        Ledger.Merged merged = ledger.putCheckpoint(checkpoint("run-2", swept(cursor(DRIVE, "d-2"), 30)), begin);

        assertThat(merged.checkpoint().getCursorsList()).containsExactly(swept(cursor(DRIVE, "d-2"), 30));
    }

    @Test
    void anEntryWithOnlyAFullSweepTimeKeepsTheCursorStoredForItsScopeOrStoresAnEmptyOne() {
        recordTree();
        long begin = ledger.takePosition();
        ledger.putCheckpoint(checkpoint("run-1", swept(cursor(null, "all-1"), 10), cursor(DRIVE, "d-1")), begin);

        Ledger.Merged merged = ledger.putCheckpoint(checkpoint("run-2", swept(cursor(null, ""), 30),
                swept(cursor(DRIVE, ""), 30), swept(cursor(SITE, ""), 30)), begin);

        assertThat(merged.skippedScopes()).isEmpty();
        assertThat(merged.checkpoint().getCursorsList()).containsExactlyInAnyOrder(swept(cursor(null, "all-1"), 30),
                swept(cursor(DRIVE, "d-1"), 30), swept(cursor(SITE, ""), 30));
        assertThat(stored(ledger)).isEqualTo(merged.checkpoint());

        Ledger.Merged later = ledger.putCheckpoint(checkpoint("run-3", cursor(SITE, "s-1")), begin);

        assertThat(later.checkpoint().getCursorsList()).contains(swept(cursor(SITE, "s-1"), 30));
    }

    @Test
    void anEntryWithNeitherACursorNorAFullSweepTimeRemovesWhatIsStoredForItsScope() {
        recordTree();
        long begin = ledger.takePosition();
        ledger.putCheckpoint(checkpoint("run-1", swept(cursor(null, "all-1"), 10), swept(cursor(DRIVE, "d-1"), 20),
                swept(cursor(SITE, ""), 20), cursor(OTHER_DRIVE, "d2-1")), begin);

        Ledger.Merged merged = ledger.putCheckpoint(checkpoint("run-2", cursor(null, ""), cursor(DRIVE, ""),
                cursor(SITE, ""), cursor(OTHER_SITE, "")), begin);

        assertThat(merged.skippedScopes()).isEmpty();
        assertThat(merged.checkpoint().getRunId()).isEqualTo("run-2");
        assertThat(merged.checkpoint().getCursorsList()).isEmpty();
        assertThat(stored(ledger)).isEqualTo(
                merged.checkpoint().toBuilder().addCursors(cursor(OTHER_DRIVE, "d2-1")).build());
    }

    @Test
    void theFullSweepTimeOfADeletedScopeGoesWithItsCursor() {
        recordTree();
        long begin = ledger.takePosition();
        ledger.putCheckpoint(checkpoint("run-1", swept(cursor(DRIVE, "d-1"), 20)), begin);
        delete(ledger, DRIVE, "run-9", "", Optional.empty());
        record(asset(DRIVE, "1").setScope(SITE));

        Ledger.Merged left = ledger.putCheckpoint(checkpoint("run-2", cursor(DRIVE, "d-2")), begin);
        Ledger.Merged merged = ledger.putCheckpoint(checkpoint("run-3", cursor(DRIVE, "d-3")),
                ledger.takePosition());

        assertThat(left.skippedScopes()).containsExactly(DRIVE);
        assertThat(left.checkpoint().getCursorsList()).isEmpty();
        assertThat(merged.checkpoint().getCursorsList()).containsExactly(cursor(DRIVE, "d-3"));
    }

    @Test
    void theCursorOfAScopeDeletedAfterThePassBeganIsLeftOutThoughTheRowLivesAgain() {
        recordTree();
        long begin = ledger.takePosition();
        delete(ledger, DRIVE, "run-9", "", Optional.empty());
        record(asset(DRIVE, "1").setScope(SITE));

        Ledger.Merged merged = ledger.putCheckpoint(
                checkpoint("run-2", cursor(DRIVE, "d"), cursor(OTHER_DRIVE, "d2")), begin);

        assertThat(merged.skippedScopes()).containsExactly(DRIVE);
        assertThat(merged.checkpoint().getCursorsList()).containsExactly(cursor(OTHER_DRIVE, "d2"));
    }

    @Test
    void theCursorOfAScopeDeletedBeforeThePassBeganIsStored() {
        recordTree();
        delete(ledger, DRIVE, "run-9", "", Optional.empty());
        record(asset(DRIVE, "1").setScope(SITE));
        long begin = ledger.takePosition();

        Ledger.Merged merged = ledger.putCheckpoint(checkpoint("run-2", cursor(DRIVE, "d")), begin);

        assertThat(merged.skippedScopes()).isEmpty();
        assertThat(merged.checkpoint().getCursorsList()).containsExactly(cursor(DRIVE, "d"));
    }

    /** The entry with the progress of a sweep that began at a position. */
    private static ScopeCursor sweeping(ScopeCursor entry, String progress, long begin) {
        return entry.toBuilder().setSweepCursor(progress).setSweepBeginPosition(begin).build();
    }

    private Ledger.Progress progress(EntityRef scope, String cursor, long begin) {
        return ledger.putSweepProgress("c1", "run-1", Optional.ofNullable(scope), cursor, begin);
    }

    @Test
    void theProgressOfASweepIsStoredBesideWhatItsScopesEntryHoldsAndReplacesTheOneBefore() {
        recordTree();
        long begin = ledger.takePosition();
        ScopeCursor drive = swept(cursor(DRIVE, "d-1"), 20);
        ledger.putCheckpoint(checkpoint("run-0", drive), begin);

        assertThat(progress(DRIVE, "p-1", begin)).isEqualTo(
                new Ledger.Progress(sweeping(drive, "p-1", begin), false));
        progress(DRIVE, "p-2", begin);
        progress(OTHER_DRIVE, "q-1", begin);
        progress(null, "w-1", begin);

        assertThat(stored(ledger).getRunId()).isEqualTo("run-1");
        assertThat(stored(ledger).getCursorsList()).containsExactlyInAnyOrder(
                sweeping(cursor(null, ""), "w-1", begin), sweeping(drive, "p-2", begin),
                sweeping(cursor(OTHER_DRIVE, ""), "q-1", begin));
    }

    @Test
    void anEmptyProgressRemovesTheProgressAloneAndTheEntryThatHoldsNothingElse() {
        recordTree();
        long begin = ledger.takePosition();
        ScopeCursor drive = swept(cursor(DRIVE, "d-1"), 20);
        ledger.putCheckpoint(checkpoint("run-0", drive), begin);
        progress(DRIVE, "p-1", begin);
        progress(OTHER_DRIVE, "q-1", begin);

        assertThat(progress(DRIVE, "", begin)).isEqualTo(new Ledger.Progress(drive, false));
        assertThat(progress(OTHER_DRIVE, "", begin)).isEqualTo(new Ledger.Progress(null, false));
        assertThat(progress(SITE, "", begin)).isEqualTo(new Ledger.Progress(null, false));

        assertThat(stored(ledger).getCursorsList()).containsExactly(drive);
    }

    @Test
    void everyMergeRemovesTheProgressOfItsScopeAndIgnoresTheOneItIsSent() {
        recordTree();
        long begin = ledger.takePosition();
        for (EntityRef scope : List.of(SITE, DRIVE, OTHER_SITE, OTHER_DRIVE)) {
            progress(scope, "p", begin);
        }

        Ledger.Merged merged = ledger.putCheckpoint(checkpoint("run-2",
                sweeping(cursor(SITE, "s-1"), "sent", 3), swept(cursor(DRIVE, ""), 20), cursor(OTHER_SITE, "")),
                begin);

        assertThat(merged.checkpoint().getCursorsList()).containsExactlyInAnyOrder(cursor(SITE, "s-1"),
                swept(cursor(DRIVE, ""), 20));
        assertThat(stored(ledger).getCursorsList()).containsExactlyInAnyOrder(cursor(SITE, "s-1"),
                swept(cursor(DRIVE, ""), 20), sweeping(cursor(OTHER_DRIVE, ""), "p", begin));
    }

    @Test
    void aDeletedScopeLosesItsProgressAndTheOneOfASweepThatBeganBeforeIsLeftOut() {
        recordTree();
        long begin = ledger.takePosition();
        progress(DRIVE, "p-1", begin);
        delete(ledger, SITE, "run-9", "", Optional.empty());
        assertThat(stored(ledger).getCursorsList()).isEmpty();
        record(asset(SITE, "1"));
        record(asset(DRIVE, "1").setScope(SITE));

        assertThat(progress(DRIVE, "p-2", begin)).isEqualTo(new Ledger.Progress(null, true));
        assertThat(stored(ledger).getCursorsList()).isEmpty();
        long next = ledger.takePosition();
        assertThat(progress(DRIVE, "p-3", next).skipped()).isFalse();
        assertThat(stored(ledger).getCursorsList()).containsExactly(sweeping(cursor(DRIVE, ""), "p-3", next));
    }

    @Test
    void aProgressNeedsItsConnectionRunAndBeginPosition() {
        assertThat(List.of(progressStatus("", "run-1", 1), progressStatus("c1", "", 1),
                progressStatus("c1", "run-1", 0))).containsOnly(Status.Code.INVALID_ARGUMENT);
    }

    private Status.Code progressStatus(String connectionId, String runId, long begin) {
        return catchThrowableOfType(StatusRuntimeException.class, () -> ledger.putSweepProgress(connectionId, runId,
                Optional.empty(), "p", begin)).getStatus().getCode();
    }

    @Test
    void aCheckpointNeedsItsConnectionRunAndBeginPosition() {
        assertThat(putStatus(checkpoint("run-1").toBuilder().clearConnectionId().build(), 1))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putStatus(checkpoint(""), 1)).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putStatus(checkpoint("run-1"), 0)).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    private Status.Code putStatus(Checkpoint checkpoint, long begin) {
        return catchThrowableOfType(StatusRuntimeException.class,
                () -> ledger.putCheckpoint(checkpoint, begin)).getStatus().getCode();
    }
}
