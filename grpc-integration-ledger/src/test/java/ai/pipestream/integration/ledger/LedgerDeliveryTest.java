package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetPhase;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.DeliveryAck;
import ai.pipestream.integration.v1.DocumentAccession;
import ai.pipestream.integration.v1.EntityAccess;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.HookResult;
import ai.pipestream.integration.v1.HookRun;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.SinkDelivery;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static ai.pipestream.integration.ledger.LedgerFixtures.access;
import static ai.pipestream.integration.ledger.LedgerFixtures.asset;
import static ai.pipestream.integration.ledger.LedgerFixtures.delete;
import static ai.pipestream.integration.ledger.LedgerFixtures.derived;
import static ai.pipestream.integration.ledger.LedgerFixtures.ref;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/** RefreshAccess, delivery state, hook runs and the reads. */
class LedgerDeliveryTest {

    private static final EntityRef PAGE = ref("page", "1");
    private static final EntityRef ACL = ref("space-acl", "S1");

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

    private static DeliveryAck ack(long revision) {
        return DeliveryAck.newBuilder()
                .setAccession(DocumentAccession.newBuilder().setDocId("doc-1").setRevision(revision))
                .build();
    }

    private Asset acked(EntityRef ref, String bindingId, long rowVersion) {
        return ledger.recordDelivery(ref, bindingId, rowVersion,
                Optional.of(DeliveryAck.getDefaultInstance()), "");
    }

    private Asset failed(EntityRef ref, String bindingId, long rowVersion, String message) {
        return ledger.recordDelivery(ref, bindingId, rowVersion, Optional.empty(), message);
    }

    private List<EntityRef> due(String bindingId, long afterPosition, boolean resolveAccess) {
        return ledger.undelivered("c1", bindingId, List.of(), afterPosition, resolveAccess, 0, "")
                .assets().stream().map(Asset::getRef).toList();
    }

    // ---- RefreshAccess ---------------------------------------------------------

    @Test
    void aRowIsNotStaleWhileItsControlsAreOlderThanItsAccess() {
        record(asset(ACL, "1"));
        record(asset(PAGE, "1").setAccess(access(ACL)));

        Ledger.Refreshed refreshed = ledger.refreshAccess(Optional.of(ACL), "", 0, "");

        assertThat(refreshed.assets()).isEmpty();
        assertThat(refreshed.nextPageToken()).isEmpty();
    }

    @Test
    void aWriteOfAControlMakesTheRowsThatNameItStaleAndARefreshGivesThemANewRowVersion() {
        record(asset(ACL, "1"));
        Asset before = record(asset(PAGE, "1").setAccess(access(ACL)));
        Asset written = record(asset(ACL, "2").setRunId("run-2"));

        Ledger.Refreshed refreshed = ledger.refreshAccess(Optional.of(ACL), "", 0, "");
        Ledger.Refreshed again = ledger.refreshAccess(Optional.of(ACL), "", 0, "");

        assertThat(refreshed.assets()).hasSize(1);
        Asset after = refreshed.assets().get(0);
        assertThat(after.getRowVersion()).isGreaterThan(written.getRowVersion());
        assertThat(after.getAccessPosition()).isEqualTo(after.getRowVersion());
        assertThat(after).isEqualTo(before.toBuilder()
                .setRowVersion(after.getRowVersion())
                .setAccessPosition(after.getAccessPosition())
                .build());
        assertThat(row(PAGE)).isEqualTo(after);
        assertThat(again.assets()).isEmpty();
    }

    @Test
    void aDeleteOfAControlMakesTheRowsThatNameItStale() {
        record(asset(ACL, "1"));
        record(asset(PAGE, "1").setAccess(access(ACL)));
        delete(ledger, ACL, "run-2", "", Optional.empty());

        assertThat(ledger.refreshAccess(Optional.of(ACL), "", 0, "").assets())
                .extracting(Asset::getRef).containsExactly(PAGE);
    }

    @Test
    void aDerivedRowIsRefreshedThroughTheAccessOfItsAncestors() {
        EntityRef text = ref("text", "1#0");
        record(asset(ACL, "1"));
        record(asset(PAGE, "1").setAccess(access(ACL)));
        record(derived(text, "t1", PAGE, "1")
                .setAccess(EntityAccess.newBuilder().addAllOf(access(ACL))));
        record(asset(ACL, "2"));

        assertThat(ledger.refreshAccess(Optional.of(ACL), "", 0, "").assets())
                .extracting(Asset::getRef).containsExactly(PAGE, text);
    }

    @Test
    void aRefreshOfAControlNeverMakesAnythingStale() {
        EntityRef parent = ref("site-acl", "root");
        record(asset(parent, "1"));
        record(asset(ACL, "1").setAccess(access(parent)));
        record(asset(PAGE, "1").setAccess(access(ACL)));
        record(asset(parent, "2"));

        Ledger.Refreshed controls = ledger.refreshAccess(Optional.of(parent), "", 0, "");
        Ledger.Refreshed pages = ledger.refreshAccess(Optional.of(ACL), "", 0, "");

        assertThat(controls.assets()).extracting(Asset::getRef).containsExactly(ACL);
        assertThat(pages.assets()).isEmpty();
    }

    @Test
    void aRefreshSkipsDeletedRowsAndRowsWithNoAccess() {
        EntityRef gone = ref("page", "gone");
        record(asset(ACL, "1"));
        record(asset(gone, "1").setAccess(access(ACL)));
        record(asset(PAGE, "1"));
        delete(ledger, gone, "run-1", "", Optional.empty());
        record(asset(ACL, "2"));

        assertThat(ledger.refreshAccess(Optional.of(ACL), "", 0, "").assets()).isEmpty();
    }

    @Test
    void aRefreshIsPagedAndRowsAlreadyRefreshedNoLongerMatch() {
        record(asset(ACL, "1"));
        for (String id : List.of("a", "b", "c")) {
            record(asset(ref("page", id), "1").setAccess(access(ACL)));
        }
        record(asset(ACL, "2"));

        Ledger.Refreshed first = ledger.refreshAccess(Optional.of(ACL), "", 2, "");
        Ledger.Refreshed second = ledger.refreshAccess(Optional.of(ACL), "", 2, "");

        assertThat(first.assets()).extracting(asset -> asset.getRef().getNativeId())
                .containsExactly("a", "b");
        assertThat(first.nextPageToken()).isNotEmpty();
        assertThat(second.assets()).extracting(asset -> asset.getRef().getNativeId())
                .containsExactly("c");
        assertThat(second.nextPageToken()).isEmpty();
    }

    @Test
    void aRefreshWithNoControlTakesEveryStaleRowOfOneConnection() {
        EntityRef otherAcl = ref("c2", "space-acl", "S1");
        EntityRef otherPage = ref("c2", "page", "1");
        record(asset(ACL, "1"));
        record(asset(otherAcl, "1"));
        record(asset(PAGE, "1").setAccess(access(ACL)));
        record(asset(otherPage, "1").setAccess(access(otherAcl)));
        record(asset(ACL, "2"));
        record(asset(otherAcl, "2"));

        Ledger.Refreshed refreshed = ledger.refreshAccess(Optional.empty(), "c1", 0, "");

        assertThat(refreshed.assets()).extracting(Asset::getRef).containsExactly(PAGE);
        assertThat(row(otherPage).getAccessPosition()).isLessThan(row(otherAcl).getChangePosition());
        assertThat(catchThrowableOfType(StatusRuntimeException.class,
                () -> ledger.refreshAccess(Optional.empty(), "", 0, "")).getStatus().getCode())
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    // ---- RecordDelivery and status ---------------------------------------------

    @Test
    void anAckSetsTheDeliveredVersionRevisionAndAccessionAndTheRowIsSynced() {
        Asset written = record(asset(PAGE, "1"));
        clock.tick();

        Asset row = ledger.recordDelivery(PAGE, "b1", written.getRowVersion(), Optional.of(ack(1)), "");

        assertThat(row.getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_SYNCED);
        assertThat(row.getRowVersion()).isEqualTo(written.getRowVersion());
        assertThat(row.getDeliveriesList()).hasSize(1);
        SinkDelivery delivery = row.getDeliveries(0);
        assertThat(delivery.getBindingId()).isEqualTo("b1");
        assertThat(delivery.getDeliveredRowVersion()).isEqualTo(written.getRowVersion());
        assertThat(delivery.getRevisionId()).isEqualTo("1");
        assertThat(delivery.getAccession()).isEqualTo(ack(1).getAccession());
        assertThat(delivery.getFailedRowVersion()).isZero();
        assertThat(delivery.hasUpdatedAt()).isTrue();
        assertThat(row(PAGE)).isEqualTo(row);
    }

    @Test
    void aLaterWriteMakesASyncedRowPendingAndKeepsItsDeliveries() {
        Asset written = record(asset(PAGE, "1"));
        Asset synced = ledger.recordDelivery(PAGE, "b1", written.getRowVersion(), Optional.of(ack(1)),
                "");

        Asset next = record(asset(PAGE, "2"));

        assertThat(next.getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
        assertThat(next.getDeliveriesList()).isEqualTo(synced.getDeliveriesList());
    }

    @Test
    void aFailureForGoodFailsTheRowUntilALaterWrite() {
        Asset one = record(asset(PAGE, "1"));
        ledger.recordDelivery(PAGE, "b1", one.getRowVersion(), Optional.of(ack(1)), "");
        Asset two = record(asset(PAGE, "2"));

        Asset failed = failed(PAGE, "b1", two.getRowVersion(), "mapping refused");
        Asset three = record(asset(PAGE, "3"));

        SinkDelivery delivery = failed.getDeliveries(0);
        assertThat(failed.getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_FAILED);
        assertThat(failed.getErrorMessage()).isEqualTo("mapping refused");
        assertThat(delivery.getFailedRowVersion()).isEqualTo(two.getRowVersion());
        assertThat(delivery.getErrorMessage()).isEqualTo("mapping refused");
        assertThat(delivery.getDeliveredRowVersion()).isEqualTo(one.getRowVersion());
        assertThat(delivery.getRevisionId()).isEqualTo("1");
        assertThat(delivery.getAccession()).isEqualTo(ack(1).getAccession());
        assertThat(three.getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
        assertThat(three.getErrorMessage()).isEmpty();
    }

    @Test
    void anAckClearsAFailureAndAnAckWithNoAccessionKeepsTheStoredOne() {
        Asset one = record(asset(PAGE, "1"));
        ledger.recordDelivery(PAGE, "b1", one.getRowVersion(), Optional.of(ack(1)), "");
        Asset two = record(asset(PAGE, "2"));
        failed(PAGE, "b1", two.getRowVersion(), "timeout for good");

        Asset row = acked(PAGE, "b1", two.getRowVersion());

        SinkDelivery delivery = row.getDeliveries(0);
        assertThat(row.getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_SYNCED);
        assertThat(row.getErrorMessage()).isEmpty();
        assertThat(delivery.getDeliveredRowVersion()).isEqualTo(two.getRowVersion());
        assertThat(delivery.getRevisionId()).isEqualTo("2");
        assertThat(delivery.getFailedRowVersion()).isZero();
        assertThat(delivery.getErrorMessage()).isEmpty();
        assertThat(delivery.getAccession()).isEqualTo(ack(1).getAccession());
    }

    @Test
    void anOutcomeForASmallerRowVersionThanTheOneStoredIsIgnored() {
        Asset one = record(asset(PAGE, "1"));
        Asset two = record(asset(PAGE, "2"));
        Asset current = acked(PAGE, "b1", two.getRowVersion());

        Asset afterAck = ledger.recordDelivery(PAGE, "b1", one.getRowVersion(), Optional.of(ack(9)), "");
        Asset afterFailure = failed(PAGE, "b1", one.getRowVersion(), "late failure");

        assertThat(afterAck).isEqualTo(current);
        assertThat(afterFailure).isEqualTo(current);
        assertThat(row(PAGE)).isEqualTo(current);
    }

    @Test
    void anAckOfAnEarlierRowVersionRecordsTheRevisionTheRowHeldThen() {
        Asset one = record(asset(PAGE, "1"));
        record(asset(PAGE, "2"));

        Asset row = acked(PAGE, "b1", one.getRowVersion());

        assertThat(row.getDeliveries(0).getRevisionId()).isEqualTo("1");
        assertThat(row.getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
    }

    @Test
    void theStatusWeighsEveryBindingThatHasAnEntry() {
        Asset one = record(asset(PAGE, "1"));
        acked(PAGE, "b1", one.getRowVersion());
        Asset two = record(asset(PAGE, "2"));

        Asset oneBehind = acked(PAGE, "b2", two.getRowVersion());
        Asset oneFailed = failed(PAGE, "b1", two.getRowVersion(), "refused");
        Asset allAcked = acked(PAGE, "b1", two.getRowVersion());

        assertThat(oneBehind.getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
        assertThat(oneFailed.getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_FAILED);
        assertThat(oneFailed.getErrorMessage()).isEqualTo("refused");
        assertThat(allAcked.getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_SYNCED);
        assertThat(allAcked.getDeliveriesList()).extracting(SinkDelivery::getBindingId)
                .containsExactly("b1", "b2");
    }

    @Test
    void anAckOfADeleteKeepsTheRowDeleted() {
        Asset one = record(asset(PAGE, "1"));
        ledger.recordDelivery(PAGE, "b1", one.getRowVersion(), Optional.of(ack(1)), "");
        Asset deleted = delete(ledger, PAGE, "run-2", "", Optional.empty()).get(0).asset();

        Asset row = acked(PAGE, "b1", deleted.getRowVersion());

        assertThat(row.getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_DELETED);
        assertThat(row.getDeliveries(0).getDeliveredRowVersion()).isEqualTo(deleted.getRowVersion());
        assertThat(row.getDeliveries(0).getAccession()).isEqualTo(ack(1).getAccession());
    }

    @Test
    void aDeliveryNeedsAKnownRowABindingAndARowVersionTheRowHasReached() {
        Asset one = record(asset(PAGE, "1"));

        assertThat(deliveryStatus(ref("page", "unknown"), "b1", 1)).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(deliveryStatus(PAGE, "", one.getRowVersion()))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(deliveryStatus(PAGE, "b1", 0)).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(deliveryStatus(PAGE, "b1", one.getRowVersion() + 1))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(row(PAGE)).isEqualTo(one);
    }

    private Status.Code deliveryStatus(EntityRef ref, String bindingId, long rowVersion) {
        return catchThrowableOfType(StatusRuntimeException.class,
                () -> acked(ref, bindingId, rowVersion)).getStatus().getCode();
    }

    // ---- ListUndelivered -------------------------------------------------------

    @Test
    void aRowIsDueUntilTheBindingAcknowledgesItsVersion() {
        Asset one = record(asset(PAGE, "1"));

        assertThat(due("b1", 0, false)).containsExactly(PAGE);
        acked(PAGE, "b1", one.getRowVersion());
        assertThat(due("b1", 0, false)).isEmpty();
        assertThat(due("b2", 0, false)).containsExactly(PAGE);
        record(asset(PAGE, "2"));
        assertThat(due("b1", 0, false)).containsExactly(PAGE);
    }

    @Test
    void aRowWrittenAtOrBeforeTheStartPositionOfABindingIsNotDue() {
        Asset one = record(asset(PAGE, "1"));
        long start = ledger.takePosition();

        assertThat(due("b1", one.getRowVersion(), false)).isEmpty();
        assertThat(due("b1", start, false)).isEmpty();
        record(asset(PAGE, "2"));
        assertThat(due("b1", start, false)).containsExactly(PAGE);
    }

    @Test
    void anAccessRefreshIsDueOnlyForABindingThatResolvesAccess() {
        record(asset(ACL, "1"));
        Asset page = record(asset(PAGE, "1").setAccess(access(ACL)));
        acked(PAGE, "b1", page.getRowVersion());
        Asset acl = record(asset(ACL, "2"));
        acked(ACL, "b1", acl.getRowVersion());

        ledger.refreshAccess(Optional.of(ACL), "", 0, "");

        assertThat(due("b1", 0, false)).isEmpty();
        assertThat(due("b1", 0, true)).containsExactly(PAGE);
        assertThat(row(PAGE).getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_SYNCED);
    }

    @Test
    void aFailedRowIsNotDueAgainUntilItIsWrittenAgain() {
        Asset one = record(asset(PAGE, "1"));
        failed(PAGE, "b1", one.getRowVersion(), "refused");

        assertThat(due("b1", 0, false)).isEmpty();
        record(asset(PAGE, "2"));
        assertThat(due("b1", 0, false)).containsExactly(PAGE);
    }

    @Test
    void aDeletedRowIsDueOnlyForABindingThatAcknowledgedAnEarlierVersion() {
        EntityRef never = ref("page", "never");
        Asset one = record(asset(PAGE, "1"));
        record(asset(never, "1"));
        acked(PAGE, "b1", one.getRowVersion());

        delete(ledger, PAGE, "run-2", "", Optional.empty());
        delete(ledger, never, "run-2", "", Optional.empty());

        assertThat(due("b1", 0, false)).containsExactly(PAGE);
        assertThat(due("b2", 0, false)).isEmpty();
    }

    // ---- RecordHookRun ---------------------------------------------------------

    private static HookRun run(String hookId, String version, String revisionId) {
        return HookRun.newBuilder().setResult(HookResult.HOOK_RESULT_COMPLETED)
                .setHookId(hookId).setHookVersion(version)
                .setRevisionId(revisionId).build();
    }

    @Test
    void aHookRunOnTheCurrentRevisionIsRecordedAndReplacesTheEarlierEntryOfTheHook() {
        Asset written = record(asset(PAGE, "1"));

        Ledger.HookRecorded first = ledger.recordHookRun(PAGE, run("parse", "1", "1"), 0);
        ledger.recordHookRun(PAGE, run("ocr", "1", "1"), 0);
        Ledger.HookRecorded second = ledger.recordHookRun(PAGE, run("parse", "2", "1"), 0);

        assertThat(first.recorded()).isTrue();
        assertThat(first.asset().getHookRuns(0).hasEndedAt()).isTrue();
        assertThat(second.recorded()).isTrue();
        assertThat(second.asset().getHookRunsList())
                .extracting(HookRun::getHookId, HookRun::getHookVersion)
                .containsExactly(org.assertj.core.groups.Tuple.tuple("ocr", "1"),
                        org.assertj.core.groups.Tuple.tuple("parse", "2"));
        assertThat(second.asset().getRowVersion()).isEqualTo(written.getRowVersion());
    }

    @Test
    void aHookRunOnARevisionTheRowHasLeftIsIgnoredAndEarlierRunsStayOnTheRow() {
        record(asset(PAGE, "1"));
        ledger.recordHookRun(PAGE, run("parse", "1", "1"), 0);
        Asset two = record(asset(PAGE, "2"));

        Ledger.HookRecorded slow = ledger.recordHookRun(PAGE, run("ocr", "1", "1"), 0);

        assertThat(two.getHookRunsList()).extracting(HookRun::getRevisionId).containsExactly("1");
        assertThat(slow.recorded()).isFalse();
        assertThat(slow.asset()).isEqualTo(two);
    }

    @Test
    void aHookRunOnADeletedRowOrOneDeletedSinceItStartedIsIgnored() {
        record(asset(PAGE, "1"));
        delete(ledger, PAGE, "run-2", "", Optional.empty());

        Ledger.HookRecorded onDeleted = ledger.recordHookRun(PAGE, run("parse", "1", "1"), 0);
        Asset revived = record(asset(PAGE, "1"));
        Ledger.HookRecorded startedBefore = ledger.recordHookRun(PAGE, run("parse", "1", "1"), 0);
        Ledger.HookRecorded startedAfter = ledger.recordHookRun(PAGE, run("parse", "1", "1"),
                revived.getDeletedPosition());

        assertThat(onDeleted.recorded()).isFalse();
        assertThat(startedBefore.recorded()).isFalse();
        assertThat(startedAfter.recorded()).isTrue();
        assertThat(row(PAGE).getHookRunsList()).hasSize(1);
    }

    @Test
    void aHookRunNeedsAKnownRowItsHookItsRevisionAndHowItEnded() {
        record(asset(PAGE, "1"));

        assertThat(hookStatus(ref("page", "unknown"), run("parse", "1", "1")))
                .isEqualTo(Status.Code.NOT_FOUND);
        assertThat(hookStatus(PAGE, run("", "1", "1"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(hookStatus(PAGE, run("parse", "1", ""))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        for (HookResult result : List.of(HookResult.HOOK_RESULT_UNSPECIFIED, HookResult.HOOK_RESULT_VETOED)) {
            assertThat(hookStatus(PAGE, run("parse", "1", "1").toBuilder().setResult(result).build()))
                    .isEqualTo(Status.Code.INVALID_ARGUMENT);
        }
    }

    private Status.Code hookStatus(EntityRef ref, HookRun run) {
        return catchThrowableOfType(StatusRuntimeException.class,
                () -> ledger.recordHookRun(ref, run, 0)).getStatus().getCode();
    }

    // ---- reads -----------------------------------------------------------------

    @Test
    void listFiltersByConnectorConnectionKindParentStatusPhaseScopeAndAccessControl() {
        EntityRef space = ref("space", "S1");
        EntityRef child = ref("page", "2");
        EntityRef elsewhere = ref("c2", "page", "1");
        EntityRef foreign = EntityRef.newBuilder().setConnectorId("microsoft").setConnectionId("c1")
                .setKind("item").setNativeId("1").build();
        record(asset(space, "1"));
        record(asset(PAGE, "1").setScope(space).setAccess(access(ACL)));
        record(asset(child, "1").setScope(space).addParents(PAGE));
        record(asset(elsewhere, "1"));
        record(asset(foreign, "1"));
        record(asset(child, "2").setScope(space).addParents(PAGE));
        delete(ledger, elsewhere, "run-2", "", Optional.empty());

        assertThat(listed(ListAssetsRequest.newBuilder()))
                .containsExactly(PAGE, child, space, elsewhere, foreign);
        assertThat(listed(ListAssetsRequest.newBuilder().setConnectorId("microsoft")))
                .containsExactly(foreign);
        assertThat(listed(ListAssetsRequest.newBuilder().setConnectionId("c2")))
                .containsExactly(elsewhere);
        assertThat(listed(ListAssetsRequest.newBuilder().addKinds("space").addKinds("item")))
                .containsExactly(space, foreign);
        assertThat(listed(ListAssetsRequest.newBuilder().setParent(PAGE))).containsExactly(child);
        assertThat(listed(ListAssetsRequest.newBuilder()
                .setStatus(AssetStatus.ASSET_STATUS_DELETED))).containsExactly(elsewhere);
        assertThat(listed(ListAssetsRequest.newBuilder().setPhase(AssetPhase.ASSET_PHASE_UPDATE)))
                .containsExactly(child);
        assertThat(listed(ListAssetsRequest.newBuilder().setScope(space)))
                .containsExactly(PAGE, child);
        assertThat(listed(ListAssetsRequest.newBuilder().setAccessControl(ACL)))
                .containsExactly(PAGE);
    }

    private List<EntityRef> listed(ListAssetsRequest.Builder request) {
        return ledger.list(request.build()).assets().stream().map(Asset::getRef).toList();
    }

    @Test
    void listPagesInAssetIdOrder() {
        for (String id : List.of("c", "a", "e", "b", "d")) {
            record(asset(ref("page", id), "1"));
        }
        List<String> seen = new ArrayList<>();
        List<Integer> sizes = new ArrayList<>();
        String token = "";
        do {
            Ledger.Page page = ledger.list(ListAssetsRequest.newBuilder().addKinds("page")
                    .setPageSize(2).setPageToken(token).build());
            page.assets().forEach(asset -> seen.add(asset.getRef().getNativeId()));
            sizes.add(page.assets().size());
            token = page.nextPageToken();
        } while (!token.isEmpty());

        assertThat(seen).containsExactly("a", "b", "c", "d", "e");
        assertThat(sizes).containsExactly(2, 2, 1);
    }

    @Test
    void revisionsAreListedNewestFirstAPageAtATime() {
        for (String revision : List.of("1", "2", "3")) {
            record(asset(PAGE, revision));
        }

        Ledger.Page first = ledger.revisions(PAGE, 2, "");
        Ledger.Page second = ledger.revisions(PAGE, 2, first.nextPageToken());

        assertThat(first.assets()).extracting(Asset::getRevisionId).containsExactly("3", "2");
        assertThat(second.assets()).extracting(Asset::getRevisionId).containsExactly("1");
        assertThat(second.nextPageToken()).isEmpty();
        assertThat(ledger.revisions(ref("page", "unknown"), 0, "").assets()).isEmpty();
        assertThat(catchThrowableOfType(StatusRuntimeException.class,
                () -> ledger.revisions(PAGE, 2, "not-a-token")).getStatus().getCode())
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void aWatcherIsToldOfTheCallsThatWriteARowAndOfNoOther() {
        AtomicInteger told = new AtomicInteger();

        Runnable cancel = ledger.watch(told::incrementAndGet);
        Asset written = record(asset(PAGE, "1"));
        assertThat(told).hasValue(1);
        record(asset(PAGE, "1"));
        ledger.markSeen(PAGE, "run-2");
        acked(PAGE, "b1", written.getRowVersion());
        ledger.recordHookRun(PAGE, run("parse", "1", "1"), 0);
        ledger.takePosition();
        assertThat(told).hasValue(1);
        record(asset(PAGE, "1").setAccess(access(ref("space-acl", "S1"))));
        assertThat(told).hasValue(2);
        delete(ledger, PAGE, "run-3", "", Optional.empty());
        assertThat(told).hasValue(3);
        cancel.run();
        record(asset(PAGE, "2"));

        assertThat(told).hasValue(3);
    }

    @Test
    void theRowsWrittenAreReadInRowVersionOrderAsTheyAreNow() {
        EntityRef other = ref("c2", "page", "z");
        for (String id : List.of("c", "a", "b")) {
            record(asset(ref("page", id), "1"));
        }
        Asset elsewhere = record(asset(other, "1"));
        Asset again = record(asset(ref("page", "a"), "2"));

        assertThat(ledger.written("", "c1", 0).rows()).extracting(asset -> asset.getRef().getNativeId())
                .containsExactly("c", "b", "a");
        assertThat(ledger.written("", "", elsewhere.getRowVersion() - 1).rows()).containsExactly(elsewhere, again);
        assertThat(ledger.written("jira", "", 0).rows()).isEmpty();
        Ledger.Written none = ledger.written("", "", again.getRowVersion());
        assertThat(none.rows()).isEmpty();
        assertThat(none.reached()).isEqualTo(again.getRowVersion());
        assertThat(none.last()).isTrue();
    }

    @Test
    void rowKeysAreOrderedByCodePointInEveryStore() {
        EntityRef bmp = ref("page", "\uFF5E");
        EntityRef supplementary = ref("page", "\uD83D\uDE00");
        record(asset(supplementary, "1"));
        record(asset(bmp, "1"));

        assertThat(listed(ListAssetsRequest.newBuilder())).containsExactly(bmp, supplementary);
    }
}
