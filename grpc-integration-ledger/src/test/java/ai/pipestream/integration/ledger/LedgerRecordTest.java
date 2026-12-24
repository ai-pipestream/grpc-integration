package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetPhase;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.EntityAccess;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.HookResult;
import ai.pipestream.integration.v1.HookRun;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.SinkDelivery;
import ai.pipestream.integration.v1.SourceGuard;
import ai.pipestream.integration.v1.SourceOfRecord;
import com.google.rpc.ErrorInfo;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.InstantSource;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static ai.pipestream.integration.ledger.LedgerFixtures.access;
import static ai.pipestream.integration.ledger.LedgerFixtures.asset;
import static ai.pipestream.integration.ledger.LedgerFixtures.delete;
import static ai.pipestream.integration.ledger.LedgerFixtures.derived;
import static ai.pipestream.integration.ledger.LedgerFixtures.ref;
import static ai.pipestream.integration.ledger.LedgerFixtures.time;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/** Positions, the RecordAsset rules and MarkAssetSeen. */
class LedgerRecordTest {

    private static final EntityRef PAGE = ref("page", "1");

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

    private Ledger.Recorded record(Asset.Builder asset) {
        return ledger.record(asset.build(), Optional.empty());
    }

    private Asset row(EntityRef ref) {
        return ledger.get(ref).orElseThrow();
    }

    private List<Asset> history(EntityRef ref) {
        return ledger.revisions(ref, 0, "").assets();
    }

    @Test
    void everyWriteSightingAndTakenPositionGetsItsOwnLargerPosition() {
        long begin = ledger.takePosition();
        long written = record(asset(PAGE, "1")).asset().getRowVersion();
        long replayed = record(asset(PAGE, "1")).asset().getSeenPosition();
        ledger.markSeen(PAGE, "run-1");
        long marked = row(PAGE).getSeenPosition();
        long taken = ledger.takePosition();

        assertThat(List.of(begin, written, replayed, marked, taken))
                .isSorted()
                .doesNotHaveDuplicates();
        assertThat(row(PAGE).getRowVersion()).isEqualTo(written);
    }

    @Test
    void writersOnManyThreadsNeverShareAPosition() throws Exception {
        int writers = 16;
        int each = 200;
        Set<Long> positions = ConcurrentHashMap.newKeySet();
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int writer = 0; writer < writers; writer++) {
                int id = writer;
                threads.submit(() -> {
                    for (int i = 0; i < each; i++) {
                        positions.add(record(asset(ref("page", id + "-" + i), "1")).asset()
                                .getRowVersion());
                        positions.add(ledger.takePosition());
                    }
                });
            }
        }

        assertThat(positions).hasSize(writers * each * 2);
        assertThat(ledger.takePosition()).isEqualTo(writers * each * 2 + 1L);
    }

    @Test
    void theFirstObservationCreatesAnInitialPendingRow() {
        Ledger.Recorded recorded = record(asset(PAGE, "1").setTitle("Home"));

        Asset row = recorded.asset();
        assertThat(recorded.written()).isTrue();
        assertThat(recorded.accessWritten()).isFalse();
        assertThat(recorded.late()).isFalse();
        assertThat(recorded.staleSource()).isFalse();
        assertThat(row.getAssetId()).isEqualTo("confluence:c1:page:1");
        assertThat(row.getPhase()).isEqualTo(AssetPhase.ASSET_PHASE_INITIAL);
        assertThat(row.getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
        assertThat(row.getTitle()).isEqualTo("Home");
        assertThat(row.getRowVersion()).isPositive();
        assertThat(row.getChangePosition()).isEqualTo(row.getRowVersion());
        assertThat(row.getSeenPosition()).isEqualTo(row.getRowVersion());
        assertThat(row.getDeletedPosition()).isZero();
        assertThat(row.hasFirstSeenAt()).isTrue();
        assertThat(row.getLastSeenAt()).isEqualTo(row.getFirstSeenAt());
        assertThat(ledger.get(PAGE)).contains(row);
        assertThat(history(PAGE)).containsExactly(row);
    }

    @Test
    void aNativeIdMayHoldAColonAndTheOtherPartsMayNot() {
        EntityRef colon = ref("page", "a:b");
        assertThat(record(asset(colon, "1")).asset().getAssetId()).isEqualTo("confluence:c1:page:a:b");

        StatusRuntimeException refused = catchThrowableOfType(StatusRuntimeException.class,
                () -> record(asset(ref("pa:ge", "1"), "1")));
        assertThat(refused.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void refAndRevisionAreRequired() {
        StatusRuntimeException noRevision = catchThrowableOfType(StatusRuntimeException.class,
                () -> record(asset(PAGE, "")));
        StatusRuntimeException noRef = catchThrowableOfType(StatusRuntimeException.class,
                () -> record(Asset.newBuilder().setRevisionId("1")));

        assertThat(noRevision.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(noRef.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(ledger.get(PAGE)).isEmpty();
    }

    @Test
    void anEntityThatNamesABrokenRefInScopeLineageOrAccessIsRefused() {
        EntityRef broken = EntityRef.newBuilder().setConnectorId("confluence").build();

        assertThat(recordStatus(asset(PAGE, "1").setScope(broken)))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(recordStatus(derived(PAGE, "1", broken, "1")))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(recordStatus(asset(PAGE, "1").setAccess(access(broken))))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(ledger.get(PAGE)).isEmpty();
        assertThat(ledger.takePosition()).isEqualTo(1);
    }

    private Status.Code recordStatus(Asset.Builder asset) {
        return catchThrowableOfType(StatusRuntimeException.class, () -> record(asset))
                .getStatus().getCode();
    }

    @Test
    void theLedgerOwnsItsFieldsWhateverTheCallerSends() {
        Ledger.Recorded recorded = record(asset(PAGE, "1")
                .setAssetId("other")
                .setPhase(AssetPhase.ASSET_PHASE_DELETE)
                .setStatus(AssetStatus.ASSET_STATUS_SYNCED)
                .setRowVersion(900)
                .setSeenPosition(900)
                .setChangePosition(900)
                .setAccessPosition(900)
                .setDeletedPosition(900)
                .setErrorMessage("x")
                .addDeliveries(SinkDelivery.newBuilder().setBindingId("b").setDeliveredRowVersion(900))
                .addHookRuns(HookRun.newBuilder().setHookId("h").setRevisionId("1")));

        Asset row = recorded.asset();
        assertThat(row.getAssetId()).isEqualTo("confluence:c1:page:1");
        assertThat(row.getPhase()).isEqualTo(AssetPhase.ASSET_PHASE_INITIAL);
        assertThat(row.getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
        assertThat(row.getRowVersion()).isEqualTo(1);
        assertThat(row.getSeenPosition()).isEqualTo(1);
        assertThat(row.getChangePosition()).isEqualTo(1);
        assertThat(row.getAccessPosition()).isZero();
        assertThat(row.getDeletedPosition()).isZero();
        assertThat(row.getErrorMessage()).isEmpty();
        assertThat(row.getDeliveriesList()).isEmpty();
        assertThat(row.getHookRunsList()).isEmpty();
    }

    @Test
    void everyCallSetsRunLastSeenAndSeenPositionOfAnExistingRow() {
        Asset first = record(asset(PAGE, "1")).asset();
        clock.tick();

        Ledger.Recorded replay = record(asset(PAGE, "1").setRunId("run-2"));

        assertThat(replay.written()).isFalse();
        assertThat(replay.asset().getRunId()).isEqualTo("run-2");
        assertThat(replay.asset().getSeenPosition()).isGreaterThan(first.getSeenPosition());
        assertThat(replay.asset().getLastSeenAt()).isNotEqualTo(first.getLastSeenAt());
        assertThat(replay.asset().getRowVersion()).isEqualTo(first.getRowVersion());
        assertThat(replay.asset().getFirstSeenAt()).isEqualTo(first.getFirstSeenAt());
    }

    // ---- rule 1 --------------------------------------------------------------

    @Test
    void aDerivedRowIsWrittenWhileItsSourceIsAsTheGuardSays() {
        EntityRef text = ref("text", "1#0");
        record(asset(PAGE, "1"));
        SourceGuard guard = SourceGuard.newBuilder().setSource(PAGE).setRevisionId("1").build();

        Ledger.Recorded recorded = ledger.record(derived(text, "t1", PAGE, "1").build(),
                Optional.of(guard));

        assertThat(recorded.written()).isTrue();
        assertThat(recorded.staleSource()).isFalse();
        assertThat(row(text).getLineage().getDerivedFrom(0))
                .isEqualTo(EntityRevision.newBuilder().setRef(PAGE).setRevisionId("1").build());
    }

    @Test
    void aDerivedRowOfASourceThatMovedToAnotherRevisionGoesToTheHistoryOnly() {
        EntityRef text = ref("text", "1#0");
        record(asset(PAGE, "1"));
        SourceGuard guard = SourceGuard.newBuilder().setSource(PAGE).setRevisionId("1").build();
        Asset written = ledger.record(derived(text, "t1", PAGE, "1").build(), Optional.of(guard))
                .asset();
        record(asset(PAGE, "2"));

        Ledger.Recorded stale = ledger.record(derived(text, "t1b", PAGE, "1").build(),
                Optional.of(guard));

        assertThat(stale.staleSource()).isTrue();
        assertThat(stale.written()).isFalse();
        assertThat(stale.accessWritten()).isFalse();
        assertThat(row(text).getRevisionId()).isEqualTo("t1");
        assertThat(row(text).getRowVersion()).isEqualTo(written.getRowVersion());
        assertThat(row(text).getSeenPosition()).isGreaterThan(written.getSeenPosition());
        assertThat(history(text)).extracting(Asset::getRevisionId).containsExactly("t1b", "t1");
        assertThat(history(text).get(0).getRowVersion()).isZero();
    }

    @Test
    void aDerivedRowOfADeletedSourceIsNeverCreated() {
        EntityRef text = ref("text", "1#0");
        record(asset(PAGE, "1"));
        SourceGuard guard = SourceGuard.newBuilder().setSource(PAGE).setRevisionId("1").build();
        delete(ledger, PAGE, "run-1", "", Optional.empty());

        Ledger.Recorded stale = ledger.record(derived(text, "t1", PAGE, "1").build(),
                Optional.of(guard));

        assertThat(stale.staleSource()).isTrue();
        assertThat(stale.asset().getAssetId()).isEqualTo("confluence:c1:text:1#0");
        assertThat(ledger.get(text)).isEmpty();
        assertThat(history(text)).hasSize(1);
    }

    @Test
    void aDerivedRowOfASourceDeletedSinceTheProducerStartedIsStaleThoughTheSourceLivesAgain() {
        EntityRef text = ref("text", "1#0");
        record(asset(PAGE, "1"));
        SourceGuard before = SourceGuard.newBuilder().setSource(PAGE).setRevisionId("1").build();
        delete(ledger, PAGE, "run-1", "", Optional.empty());
        Asset revived = record(asset(PAGE, "1")).asset();

        Ledger.Recorded stale = ledger.record(derived(text, "t1", PAGE, "1").build(),
                Optional.of(before));
        Ledger.Recorded current = ledger.record(derived(text, "t1", PAGE, "1").build(),
                Optional.of(before.toBuilder().setDeletedPosition(revived.getDeletedPosition()).build()));

        assertThat(revived.getDeletedPosition()).isPositive();
        assertThat(stale.staleSource()).isTrue();
        assertThat(current.staleSource()).isFalse();
        assertThat(current.written()).isTrue();
    }

    @Test
    void aGuardOnASourceTheLedgerDoesNotHoldIsStale() {
        Ledger.Recorded stale = ledger.record(derived(ref("text", "1#0"), "t1", PAGE, "1").build(),
                Optional.of(SourceGuard.newBuilder().setSource(PAGE).setRevisionId("1").build()));

        assertThat(stale.staleSource()).isTrue();
    }

    // ---- rule 2 --------------------------------------------------------------

    private static final EntityRef OTHER_PAGE = ref("page", "2");
    private static final EntityRef TEXT = ref("text", "shared");

    private StatusRuntimeException lineageConflict(Asset.Builder asset) throws Exception {
        StatusRuntimeException conflict = catchThrowableOfType(StatusRuntimeException.class, () -> record(asset));
        assertThat(conflict.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(StatusProto.fromThrowable(conflict).getDetails(0).unpack(ErrorInfo.class).getReason())
                .isEqualTo("LINEAGE_CONFLICT");
        return conflict;
    }

    @Test
    void aLiveDerivedRowIsNotWrittenFromAnotherSourceEntity() throws Exception {
        record(asset(PAGE, "1"));
        record(asset(OTHER_PAGE, "1"));
        Asset owned = record(derived(TEXT, "d1", PAGE, "1")).asset();

        StatusRuntimeException conflict = lineageConflict(derived(TEXT, "d2", OTHER_PAGE, "1").setTitle("Other"));

        ErrorInfo info = StatusProto.fromThrowable(conflict).getDetails(0).unpack(ErrorInfo.class);
        assertThat(info.getDomain()).isEqualTo("integration.pipestream.ai");
        assertThat(info.getMetadataMap()).containsEntry("asset_id", "confluence:c1:text:shared")
                .containsEntry("derived_from", "confluence:c1:page:1");
        Asset kept = row(TEXT);
        assertThat(kept.getRevisionId()).isEqualTo("d1");
        assertThat(kept.getLineage()).isEqualTo(owned.getLineage());
        assertThat(kept.getTitle()).isEmpty();
        assertThat(kept.getRowVersion()).isEqualTo(owned.getRowVersion());
        assertThat(history(TEXT)).hasSize(1);
        assertThat(ledger.list(ListAssetsRequest.newBuilder().setDerivedFrom(PAGE)
                .build()).assets()).extracting(Asset::getRef).containsExactly(TEXT);
    }

    @Test
    void aLiveDerivedRowIsWrittenAgainFromAnyRevisionOfItsSourceEntity() {
        record(asset(PAGE, "1"));
        record(derived(TEXT, "d1", PAGE, "1"));
        record(asset(PAGE, "2"));

        Ledger.Recorded next = record(derived(TEXT, "d2", PAGE, "2"));

        assertThat(next.written()).isTrue();
        assertThat(row(TEXT).getLineage().getDerivedFrom(0).getRevisionId()).isEqualTo("2");
    }

    @Test
    void aRowDerivedFromSeveralEntitiesIsWrittenFromAnyOfThem() {
        Asset.Builder both = derived(TEXT, "d1", PAGE, "1");
        both.getLineageBuilder().addDerivedFrom(EntityRevision.newBuilder().setRef(OTHER_PAGE).setRevisionId("1"));
        record(both);

        assertThat(record(derived(TEXT, "d2", OTHER_PAGE, "2")).written()).isTrue();
    }

    @Test
    void aLiveRowIsNotTurnedIntoADerivedOneNorBack() throws Exception {
        record(asset(PAGE, "1"));
        record(derived(TEXT, "d1", PAGE, "1"));

        assertThat(lineageConflict(asset(TEXT, "2")).getStatus().getDescription())
                .contains("derived from confluence:c1:page:1");
        assertThat(lineageConflict(derived(PAGE, "2", OTHER_PAGE, "1")).getStatus().getDescription())
                .contains("not derived");
        assertThat(row(TEXT).getRevisionId()).isEqualTo("d1");
        assertThat(row(PAGE).getRevisionId()).isEqualTo("1");
    }

    @Test
    void aDeletedDerivedRowLivesAgainFromAnotherSourceEntity() {
        record(asset(PAGE, "1"));
        record(asset(OTHER_PAGE, "1"));
        record(derived(TEXT, "d1", PAGE, "1"));
        delete(ledger, TEXT, "run-2", "", Optional.empty());

        Ledger.Recorded revived = record(derived(TEXT, "d2", OTHER_PAGE, "1"));

        assertThat(revived.written()).isTrue();
        assertThat(row(TEXT).getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
        assertThat(row(TEXT).getLineage().getDerivedFrom(0).getRef()).isEqualTo(OTHER_PAGE);
    }

    @Test
    void aLineageConflictComesBeforeLateness() throws Exception {
        record(asset(PAGE, "1"));
        record(asset(OTHER_PAGE, "1"));
        record(derived(TEXT, "d1", PAGE, "1").setObservedAt(time(200)));

        lineageConflict(derived(TEXT, "d2", OTHER_PAGE, "1").setObservedAt(time(100)));

        assertThat(history(TEXT)).hasSize(1);
    }

    // ---- rule 3 --------------------------------------------------------------

    @Test
    void anObservationOlderThanTheRowIsLateAndChangesNeitherRevisionNorAccess() {
        EntityAccess stored = access(ref("space-acl", "S1"));
        Asset current = record(asset(PAGE, "2").setObservedAt(time(100)).setAccess(stored)).asset();

        Ledger.Recorded late = record(asset(PAGE, "1").setObservedAt(time(50))
                .setAccess(access(ref("space-acl", "S2"))));

        assertThat(late.late()).isTrue();
        assertThat(late.written()).isFalse();
        assertThat(late.accessWritten()).isFalse();
        assertThat(late.asset().getRevisionId()).isEqualTo("2");
        assertThat(late.asset().getAccess()).isEqualTo(stored);
        assertThat(late.asset().getRowVersion()).isEqualTo(current.getRowVersion());
        assertThat(late.asset().getObservedAt()).isEqualTo(time(100));
        assertThat(late.asset().getSeenPosition()).isGreaterThan(current.getSeenPosition());
        assertThat(history(PAGE)).extracting(Asset::getRevisionId).containsExactly("1", "2");
    }

    @Test
    void anObservationWithNoObservedAtIsNeverLate() {
        record(asset(PAGE, "2").setObservedAt(time(100)));

        Ledger.Recorded recorded = record(asset(PAGE, "3"));

        assertThat(recorded.late()).isFalse();
        assertThat(recorded.written()).isTrue();
        assertThat(recorded.asset().getObservedAt()).isEqualTo(time(100));
    }

    @Test
    void aLateObservationNeverBringsADeletedRowBack() {
        record(asset(PAGE, "1").setObservedAt(time(100)));
        delete(ledger, PAGE, "run-1", "", Optional.of(time(200)));

        Ledger.Recorded late = record(asset(PAGE, "2").setObservedAt(time(150)));

        assertThat(late.late()).isTrue();
        assertThat(row(PAGE).getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_DELETED);
        assertThat(row(PAGE).getRevisionId()).isEqualTo("1");
    }

    // ---- rule 4 --------------------------------------------------------------

    @Test
    void aDeletedRowLivesAgainOnTheRevisionAndFingerprintItWasDeletedWith() {
        record(asset(PAGE, "1"));
        ledger.recordHookRun(PAGE, HookRun.newBuilder().setResult(HookResult.HOOK_RESULT_COMPLETED)
                .setHookId("h").setRevisionId("1").build(), 0);
        Asset deleted = delete(ledger, PAGE, "run-1", "", Optional.empty()).get(0).asset();

        Ledger.Recorded revived = record(asset(PAGE, "1"));

        assertThat(revived.written()).isTrue();
        assertThat(revived.asset().getPhase()).isEqualTo(AssetPhase.ASSET_PHASE_UPDATE);
        assertThat(revived.asset().getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
        assertThat(revived.asset().getRowVersion()).isGreaterThan(deleted.getRowVersion());
        assertThat(revived.asset().getChangePosition()).isEqualTo(revived.asset().getRowVersion());
        assertThat(revived.asset().getDeletedPosition()).isEqualTo(deleted.getDeletedPosition());
        assertThat(revived.asset().hasDeletedAt()).isFalse();
        assertThat(revived.asset().getHookRunsList()).isEmpty();
    }

    // ---- rules 5 and 6 -------------------------------------------------------

    @Test
    void aPartialEnvelopeOfTheCurrentRevisionWritesNothingAndIsNeverAConflict() {
        Asset full = record(asset(PAGE, "1").setTitle("Full").setObservedAt(time(100))).asset();

        Ledger.Recorded partial = record(asset(PAGE, "1").setPartial(true).setFingerprint("other")
                .setTitle("").setObservedAt(time(200)));

        assertThat(partial.written()).isFalse();
        assertThat(partial.late()).isFalse();
        assertThat(partial.asset().getPartial()).isFalse();
        assertThat(partial.asset().getFingerprint()).isEqualTo("fp-1");
        assertThat(partial.asset().getTitle()).isEqualTo("Full");
        assertThat(partial.asset().getRowVersion()).isEqualTo(full.getRowVersion());
        assertThat(partial.asset().getObservedAt()).isEqualTo(time(200));
        assertThat(history(PAGE)).containsExactly(full);
    }

    @Test
    void aFullEnvelopeOverARowHeldOnlyAsPartialIsAWrite() {
        Asset partial = record(asset(PAGE, "1").setPartial(true).setFingerprint("p")
                .setPreviousRevisionId("0")).asset();

        Ledger.Recorded full = record(asset(PAGE, "1").setTitle("Full"));

        assertThat(partial.getPartial()).isTrue();
        assertThat(full.written()).isTrue();
        assertThat(full.asset().getPartial()).isFalse();
        assertThat(full.asset().getTitle()).isEqualTo("Full");
        assertThat(full.asset().getPhase()).isEqualTo(AssetPhase.ASSET_PHASE_UPDATE);
        assertThat(full.asset().getPreviousRevisionId()).isEqualTo("0");
        assertThat(full.asset().getRowVersion()).isGreaterThan(partial.getRowVersion());
        assertThat(full.asset().getFirstSeenAt()).isEqualTo(partial.getFirstSeenAt());
    }

    @Test
    void aPartialEnvelopeRecordedAgainIsAReplay() {
        Asset partial = record(asset(PAGE, "1").setPartial(true)).asset();

        Ledger.Recorded again = record(asset(PAGE, "1").setPartial(true));

        assertThat(again.written()).isFalse();
        assertThat(again.asset().getRowVersion()).isEqualTo(partial.getRowVersion());
        assertThat(history(PAGE)).hasSize(1);
    }

    // ---- rule 7 --------------------------------------------------------------

    @Test
    void aReplayWritesNoRevisionAndMovesObservedAtForward() {
        Asset first = record(asset(PAGE, "1").setObservedAt(time(100))).asset();

        Ledger.Recorded replay = record(asset(PAGE, "1").setObservedAt(time(200)));

        assertThat(replay.written()).isFalse();
        assertThat(replay.accessWritten()).isFalse();
        assertThat(replay.late()).isFalse();
        assertThat(replay.asset().getRowVersion()).isEqualTo(first.getRowVersion());
        assertThat(replay.asset().getChangePosition()).isEqualTo(first.getChangePosition());
        assertThat(replay.asset().getObservedAt()).isEqualTo(time(200));
        assertThat(history(PAGE)).hasSize(1);
    }

    // ---- rule 8 --------------------------------------------------------------

    @Test
    void theCurrentRevisionWithAnotherFingerprintIsARevisionConflict() throws Exception {
        Asset first = record(asset(PAGE, "1")).asset();

        StatusRuntimeException conflict = catchThrowableOfType(StatusRuntimeException.class,
                () -> record(asset(PAGE, "1").setFingerprint("other").setTitle("Changed")));

        assertThat(conflict.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        ErrorInfo info = StatusProto.fromThrowable(conflict).getDetails(0).unpack(ErrorInfo.class);
        assertThat(info.getReason()).isEqualTo("REVISION_CONFLICT");
        assertThat(info.getDomain()).isEqualTo("integration.pipestream.ai");
        assertThat(info.getMetadataMap())
                .containsEntry("asset_id", "confluence:c1:page:1")
                .containsEntry("revision_id", "1");
        assertThat(row(PAGE).getFingerprint()).isEqualTo("fp-1");
        assertThat(row(PAGE).getTitle()).isEmpty();
        assertThat(row(PAGE).getRowVersion()).isEqualTo(first.getRowVersion());
        assertThat(row(PAGE).getSeenPosition()).isGreaterThan(first.getSeenPosition());
        assertThat(history(PAGE)).hasSize(1);
    }

    // ---- rule 9 --------------------------------------------------------------

    @Test
    void anyOtherRevisionIsWrittenAlsoOneTheRowHeldBefore() {
        Asset one = record(asset(PAGE, "1")).asset();
        Asset two = record(asset(PAGE, "2")).asset();

        Ledger.Recorded back = record(asset(PAGE, "1"));

        assertThat(two.getPhase()).isEqualTo(AssetPhase.ASSET_PHASE_UPDATE);
        assertThat(two.getPreviousRevisionId()).isEqualTo("1");
        assertThat(two.getFirstSeenAt()).isEqualTo(one.getFirstSeenAt());
        assertThat(back.written()).isTrue();
        assertThat(back.asset().getRevisionId()).isEqualTo("1");
        assertThat(back.asset().getPreviousRevisionId()).isEqualTo("2");
        assertThat(List.of(one.getRowVersion(), two.getRowVersion(), back.asset().getRowVersion()))
                .isSorted()
                .doesNotHaveDuplicates();
        assertThat(history(PAGE)).extracting(Asset::getRevisionId).containsExactly("1", "2", "1");
    }

    @Test
    void aWriteKeepsRunCursorAndObservedAtTheCallerLeavesUnset() {
        record(asset(PAGE, "1").setCursor("c1").setObservedAt(time(100)));

        Asset next = record(asset(PAGE, "2").clearRunId()).asset();

        assertThat(next.getRunId()).isEqualTo("run-1");
        assertThat(next.getCursor()).isEqualTo("c1");
        assertThat(next.getObservedAt()).isEqualTo(time(100));
    }

    @Test
    void aSourceOfRecordIsKeptAndMarkedWhenALaterObservationHasNoMarker() {
        SourceOfRecord original = SourceOfRecord.newBuilder()
                .setOriginal(EntityRevision.newBuilder().setRef(ref("page", "origin")).setRevisionId("7"))
                .build();
        record(asset(PAGE, "1").setSourceOfRecord(original));

        Asset next = record(asset(PAGE, "2")).asset();

        assertThat(next.getSourceOfRecord())
                .isEqualTo(original.toBuilder().setMarkerMissing(true).build());
    }

    // ---- access ----------------------------------------------------------------

    @Test
    void accessIsStoredWithTheFirstWrite() {
        EntityAccess access = access(ref("space-acl", "S1"));

        Ledger.Recorded recorded = record(asset(PAGE, "1").setAccess(access));

        Asset row = recorded.asset();
        assertThat(recorded.written()).isTrue();
        assertThat(recorded.accessWritten()).isFalse();
        assertThat(row.getAccess()).isEqualTo(access);
        assertThat(row.getAccessFingerprint()).hasSize(64);
        assertThat(row.getAccessRunId()).isEqualTo("run-1");
        assertThat(row.getAccessRevisionId()).isEqualTo("1");
        assertThat(row.getAccessPosition()).isEqualTo(row.getRowVersion());
    }

    @Test
    void theSameAccessOnAReplayWritesNothing() {
        EntityAccess access = access(ref("space-acl", "S1"));
        Asset first = record(asset(PAGE, "1").setAccess(access)).asset();

        Ledger.Recorded replay = record(asset(PAGE, "1").setAccess(access));

        assertThat(replay.accessWritten()).isFalse();
        assertThat(replay.asset().getRowVersion()).isEqualTo(first.getRowVersion());
        assertThat(replay.asset().getAccessPosition()).isEqualTo(first.getAccessPosition());
    }

    @Test
    void anAccessChangeOnAReplayIsStoredWithANewRowVersion() {
        Asset first = record(asset(PAGE, "1").setAccess(access(ref("space-acl", "S1")))).asset();
        EntityAccess changed = access(ref("space-acl", "S1"), ref("restriction", "1"));

        Ledger.Recorded replay = record(asset(PAGE, "1").setRunId("run-2").setAccess(changed));

        Asset row = replay.asset();
        assertThat(replay.written()).isFalse();
        assertThat(replay.accessWritten()).isTrue();
        assertThat(row.getAccess()).isEqualTo(changed);
        assertThat(row.getAccessFingerprint()).isNotEqualTo(first.getAccessFingerprint());
        assertThat(row.getAccessRunId()).isEqualTo("run-2");
        assertThat(row.getRowVersion()).isGreaterThan(first.getRowVersion());
        assertThat(row.getChangePosition()).isEqualTo(row.getRowVersion());
        assertThat(row.getAccessPosition()).isEqualTo(row.getRowVersion());
        assertThat(row.getRevisionId()).isEqualTo("1");
    }

    @Test
    void aWriteThatLeavesAccessUnsetKeepsTheStoredAccess() {
        EntityAccess access = access(ref("space-acl", "S1"));
        Asset first = record(asset(PAGE, "1").setAccess(access)).asset();

        Asset second = record(asset(PAGE, "2")).asset();
        Asset third = record(asset(PAGE, "3").setAccess(access)).asset();

        assertThat(second.getAccess()).isEqualTo(access);
        assertThat(second.getAccessRevisionId()).isEqualTo("1");
        assertThat(second.getAccessPosition()).isEqualTo(first.getAccessPosition());
        assertThat(third.getAccessRevisionId()).isEqualTo("3");
        assertThat(third.getAccessPosition()).isEqualTo(first.getAccessPosition());
    }

    @Test
    void accessFirstReadOnALaterReplayIsStored() {
        Asset first = record(asset(PAGE, "1")).asset();

        Ledger.Recorded replay = record(asset(PAGE, "1").setAccess(access(ref("space-acl", "S1"))));

        assertThat(first.hasAccess()).isFalse();
        assertThat(replay.accessWritten()).isTrue();
        assertThat(replay.asset().hasAccess()).isTrue();
    }

    // ---- MarkAssetSeen ---------------------------------------------------------

    @Test
    void markSeenMovesOnlyRunLastSeenAndSeenPositionOfALiveRow() {
        Asset first = record(asset(PAGE, "1")).asset();
        clock.tick();

        boolean found = ledger.markSeen(PAGE, "run-2");

        Asset row = row(PAGE);
        assertThat(found).isTrue();
        assertThat(row.getSeenPosition()).isGreaterThan(first.getSeenPosition());
        assertThat(row.getRunId()).isEqualTo("run-2");
        assertThat(row).isEqualTo(first.toBuilder()
                .setSeenPosition(row.getSeenPosition())
                .setLastSeenAt(row.getLastSeenAt())
                .setRunId("run-2")
                .build());
    }

    @Test
    void markSeenLeavesADeletedRowAndCreatesNoRow() {
        record(asset(PAGE, "1"));
        Asset deleted = delete(ledger, PAGE, "run-1", "", Optional.empty()).get(0).asset();

        assertThat(ledger.markSeen(PAGE, "run-2")).isFalse();
        assertThat(row(PAGE)).isEqualTo(deleted);
        assertThat(ledger.markSeen(ref("page", "unknown"), "run-2")).isFalse();
        assertThat(ledger.get(ref("page", "unknown"))).isEmpty();
    }
}
