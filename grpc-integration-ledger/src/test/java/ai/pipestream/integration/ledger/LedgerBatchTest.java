package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.HookResult;
import ai.pipestream.integration.v1.HookRun;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.SourceGuard;
import ai.pipestream.integration.v1.WriteReceipt;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.IntStream;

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

/** What a call answers and leaves stored when other calls write between its batches. */
class LedgerBatchTest {

    private static final EntityRef SPACE = ref("space", "S1");
    private static final EntityRef OTHER_SPACE = ref("space", "S2");
    private static final int PAGES = 8;

    private final LedgerFixtures.TestClock clock = new LedgerFixtures.TestClock();
    private final List<Ledger> opened = new ArrayList<>();
    private HoldingStore store;
    private Ledger ledger;

    /** Opens a store the tests run against, a new one each time. */
    LedgerStore openStore() throws Exception {
        return new MemoryLedgerStore();
    }

    @BeforeEach
    void open() throws Exception {
        store = new HoldingStore(openStore());
        ledger = new Ledger(store, clock, 1);
        opened.add(ledger);
    }

    @AfterEach
    void close() {
        opened.forEach(Ledger::close);
    }

    private static EntityRef page(int number) {
        return ref("page", "p" + number);
    }

    private static List<EntityRef> pages(int... numbers) {
        return IntStream.of(numbers).mapToObj(LedgerBatchTest::page).toList();
    }

    private Asset record(Asset.Builder asset) {
        return ledger.record(asset.build(), Optional.empty()).asset();
    }

    private Asset row(EntityRef ref) {
        return ledger.get(ref).orElseThrow();
    }

    private AssetStatus status(EntityRef ref) {
        return row(ref).getStatus();
    }

    /** A space with its pages. */
    private void recordSpace() {
        record(asset(SPACE, "1"));
        for (int i = 0; i < PAGES; i++) {
            record(asset(page(i), "1").setScope(SPACE).setObservedAt(time(100)));
        }
    }

    private static List<EntityRef> refs(List<Ledger.Deleted> marked) {
        return marked.stream().map(deleted -> deleted.asset().getRef()).toList();
    }

    private static List<EntityRef> listed(Ledger.Page page) {
        return page.assets().stream().map(Asset::getRef).toList();
    }

    // ---- lists -----------------------------------------------------------------

    @Test
    void aListReturnsWhatEachRowIsWhenItGetsThere() throws Exception {
        recordSpace();
        store.reset();
        store.queueDuring(3, () -> record(asset(page(0), "2").setScope(SPACE)));
        store.queueDuring(3, () -> record(asset(page(6), "2").setScope(SPACE)));
        store.queueDuring(3, () -> record(asset(ref("page", "p00"), "1").setScope(SPACE)));
        store.queueDuring(3, () -> record(asset(ref("page", "p55"), "1").setScope(SPACE)));
        store.queueDuring(3, () -> delete(ledger, page(7), "run-2", "", Optional.empty()));

        Ledger.Page page = ledger.list(ListAssetsRequest.newBuilder().setScope(SPACE)
                .setStatus(AssetStatus.ASSET_STATUS_PENDING).setPageSize(100).build());
        store.joinQueued();

        assertThat(listed(page)).containsExactly(page(0), page(1), page(2), page(3), page(4), page(5),
                ref("page", "p55"), page(6));
        assertThat(page.assets()).extracting(Asset::getRevisionId)
                .containsExactly("1", "1", "1", "1", "1", "1", "1", "2");
        assertThat(page.nextPageToken()).isEmpty();
    }

    @Test
    void theNextPageGoesOnAfterTheLastRowWhateverWasWrittenInBetween() {
        recordSpace();
        ListAssetsRequest request = ListAssetsRequest.newBuilder().setScope(SPACE)
                .setStatus(AssetStatus.ASSET_STATUS_PENDING).setPageSize(3).build();

        Ledger.Page first = ledger.list(request);
        delete(ledger, page(2), "run-2", "", Optional.empty());
        delete(ledger, page(3), "run-2", "", Optional.empty());
        record(asset(ref("page", "p1x"), "1").setScope(SPACE));
        Ledger.Page second = ledger.list(request.toBuilder().setPageToken(first.nextPageToken()).build());
        Ledger.Page last = ledger.list(request.toBuilder().setPageToken(second.nextPageToken()).build());

        assertThat(listed(first)).isEqualTo(pages(0, 1, 2));
        assertThat(listed(second)).isEqualTo(pages(4, 5, 6));
        assertThat(listed(last)).isEqualTo(pages(7));
        assertThat(last.nextPageToken()).isEmpty();
    }

    @Test
    void everyFilterFillsItsPagesAndAnswersTheRowsItMatchesOnce() {
        EntityRef acl = ref("acl", "a1");
        for (String connection : List.of("c1", "c2")) {
            for (int i = 0; i < 12; i++) {
                EntityRef ref = ref(connection, i % 3 == 0 ? "page" : "file", "n" + i);
                Asset.Builder asset = i % 4 == 0 ? derived(ref, "1", SPACE, "1") : asset(ref, "1");
                if (i % 2 == 0) {
                    asset.setScope(i % 6 == 0 ? OTHER_SPACE : SPACE);
                }
                if (i % 5 == 0) {
                    asset.setAccess(access(acl));
                }
                asset.addParents(i < 6 ? SPACE : OTHER_SPACE);
                record(asset);
            }
            delete(ledger, ref(connection, "file", "n5"), "run-2", "", Optional.empty());
        }
        ledger.recordWriteReceipt(WriteReceipt.newBuilder().setEntity(ref("page", "receipt"))
                .setRevisionId("1").build(), "b1");
        List<Asset> every = ledger.list(ListAssetsRequest.newBuilder().setPageSize(1000).build()).assets();
        assertThat(every).hasSize(24).isSortedAccordingTo(Comparator.comparing(Asset::getAssetId, AssetIds.ORDER));
        ListAssetsRequest all = ListAssetsRequest.getDefaultInstance();
        Map<ListAssetsRequest, Predicate<Asset>> filters = Map.of(
                all.toBuilder().setConnectorId("confluence").build(), row -> true,
                all.toBuilder().setConnectorId("conf").build(), row -> false,
                all.toBuilder().setConnectionId("c2").build(), row -> row.getRef().getConnectionId().equals("c2"),
                all.toBuilder().setConnectorId("confluence").setConnectionId("c1").addKinds("file").addKinds("page")
                        .addKinds("none").build(), row -> row.getRef().getConnectionId().equals("c1"),
                all.toBuilder().addKinds("page").build(), row -> row.getRef().getKind().equals("page"),
                all.toBuilder().setConnectionId("c1").setScope(SPACE).build(),
                row -> row.getRef().getConnectionId().equals("c1") && row.getScope().equals(SPACE),
                all.toBuilder().setAccessControl(acl).addKinds("file").build(),
                row -> row.hasAccess() && row.getRef().getKind().equals("file"),
                all.toBuilder().setDerivedFrom(SPACE).setScope(OTHER_SPACE).build(),
                row -> row.hasLineage() && row.getScope().equals(OTHER_SPACE),
                all.toBuilder().setParent(OTHER_SPACE).setProducerId("parse").build(),
                row -> row.getParentsList().contains(OTHER_SPACE) && row.hasLineage(),
                all.toBuilder().setConnectionId("c1").setStatus(AssetStatus.ASSET_STATUS_DELETED).build(),
                row -> row.getRef().getConnectionId().equals("c1") && row.hasDeletedAt());

        filters.forEach((filter, matches) -> {
            List<Asset> matching = every.stream().filter(matches).toList();
            for (int size : new int[] {1, 2, 3, 5, 100}) {
                List<Asset> answered = new ArrayList<>();
                String token = "";
                do {
                    Ledger.Page page = ledger.list(filter.toBuilder().setPageSize(size).setPageToken(token).build());
                    token = page.nextPageToken();
                    if (!token.isEmpty()) {
                        assertThat(page.assets()).as("a page of %s of %s", size, filter).hasSize(size);
                    }
                    answered.addAll(page.assets());
                } while (!token.isEmpty());
                assertThat(answered).as("pages of %s of %s", size, filter).isEqualTo(matching);
            }
        });
    }

    // ---- reconcile -------------------------------------------------------------

    @Test
    void aReconcileLeavesRowsSeenOrRecordedBetweenItsBatches() throws Exception {
        recordSpace();
        long begin = ledger.takePosition();
        store.reset();
        store.queueDuring(2, () -> assertThat(ledger.markSeen(page(5), "run-3")).isTrue());
        store.queueDuring(2, () -> record(asset(page(6), "2").setScope(SPACE)));
        store.queueDuring(2, () -> record(asset(page(7), "1").setScope(SPACE)));
        store.queueDuring(2, () -> record(asset(page(8), "1").setScope(SPACE)));

        List<Ledger.Deleted> marked = reconcile(ledger, "c1", "run-2", List.of("page"), Optional.of(SPACE), begin,
                Optional.empty());
        store.joinQueued();

        assertThat(refs(marked)).isEqualTo(pages(0, 1, 2, 3, 4));
        assertThat(marked).noneMatch(Ledger.Deleted::cascaded);
        assertThat(pages(0, 1, 2, 3, 4)).allSatisfy(ref ->
                assertThat(status(ref)).isEqualTo(AssetStatus.ASSET_STATUS_DELETED));
        assertThat(pages(5, 6, 7, 8)).allSatisfy(ref ->
                assertThat(status(ref)).isEqualTo(AssetStatus.ASSET_STATUS_PENDING));
        assertThat(row(page(5)).getRunId()).isEqualTo("run-3");
        assertThat(reconcile(ledger, "c1", "run-2", List.of("page"), Optional.of(SPACE), begin, Optional.empty()))
                .isEmpty();
    }

    @Test
    void aRowSeenAfterAReconcileFoundItAndBeforeItIsMarkedSurvives() throws Exception {
        recordSpace();
        long begin = ledger.takePosition();
        store.reset();
        store.queueDuring(0, () -> assertThat(ledger.markSeen(page(0), "run-3")).isTrue());

        List<Ledger.Deleted> marked = reconcile(ledger, "c1", "run-2", List.of("page"), Optional.of(SPACE), begin,
                Optional.empty());
        store.joinQueued();

        assertThat(store.holdsOfQueued()).containsExactly(1);
        assertThat(refs(marked)).isEqualTo(pages(1, 2, 3, 4, 5, 6, 7));
        assertThat(status(page(0))).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
    }

    @Test
    void aRowDeletedAndRecordedAgainBetweenTheBatchesOfAReconcileLives() throws Exception {
        recordSpace();
        long begin = ledger.takePosition();
        store.reset();
        store.queueDuring(2, () -> ledger.delete(page(0), "run-3", "", Optional.empty(), marked -> { }));
        store.queueDuring(2, () -> ledger.delete(page(6), "run-3", "", Optional.empty(), marked -> { }));
        store.queueDuring(5, () -> record(asset(page(6), "1").setScope(SPACE)));

        List<Ledger.Deleted> marked = reconcile(ledger, "c1", "run-2", List.of("page"), Optional.of(SPACE), begin,
                Optional.empty());
        store.joinQueued();

        assertThat(refs(marked)).isEqualTo(pages(0, 1, 2, 3, 4, 5, 7));
        assertThat(status(page(6))).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
    }

    @Test
    void aReconcileThatFailsPartWayMarksTheRestWhenItIsRepeated() {
        recordSpace();
        record(asset(OTHER_SPACE, "1"));
        for (int i = 0; i < PAGES; i++) {
            record(derived(ref("text", "t" + i), "1", page(i), "1"));
        }
        long begin = ledger.takePosition();
        List<Ledger.Deleted> first = new ArrayList<>();
        store.failAfter(7);

        assertThatThrownBy(() -> ledger.reconcile("c1", "run-2", List.of("page"), Optional.of(SPACE), begin,
                Optional.of(time(500)), first::add)).hasMessage("the disk is full");
        store.repair();

        assertThat(first).hasSize(7).allSatisfy(deleted ->
                assertThat(row(deleted.asset().getRef())).isEqualTo(deleted.asset()));
        List<Ledger.Deleted> second = reconcile(ledger, "c1", "run-2", List.of("page"), Optional.of(SPACE), begin,
                Optional.of(time(500)));

        assertThat(second).hasSize(9);
        List<EntityRef> marked = new ArrayList<>(refs(first));
        marked.addAll(refs(second));
        assertThat(marked).doesNotHaveDuplicates()
                .containsAll(pages(0, 1, 2, 3, 4, 5, 6, 7)).contains(ref("text", "t0"), ref("text", "t7"));
        assertThat(marked).allSatisfy(ref -> {
            assertThat(status(ref)).isEqualTo(AssetStatus.ASSET_STATUS_DELETED);
            assertThat(row(ref).getRunId()).isEqualTo("run-2");
            assertThat(row(ref).getObservedAt()).isEqualTo(time(500));
        });
        assertThat(status(SPACE)).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
        assertThat(status(OTHER_SPACE)).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
        assertThat(store.cascades()).isEmpty();
        assertThat(reconcile(ledger, "c1", "run-2", List.of("page"), Optional.of(SPACE), begin, Optional.empty()))
                .isEmpty();
    }

    @Test
    void aReconcilePassesOverRowsThatHoldAWriteReceiptAlone() {
        recordSpace();
        for (int i = 0; i < 3; i++) {
            ledger.recordWriteReceipt(WriteReceipt.newBuilder().setEntity(ref("space", "S1" + i))
                    .setRevisionId("1").build(), "b1");
        }
        long begin = ledger.takePosition();

        List<Ledger.Deleted> marked = reconcile(ledger, "c1", "run-2", List.of("space", "space"), Optional.empty(),
                begin, Optional.empty());

        assertThat(refs(marked)).hasSize(PAGES + 1).startsWith(SPACE);
        assertThat(status(ref("space", "S11"))).isEqualTo(AssetStatus.ASSET_STATUS_UNSPECIFIED);
    }

    // ---- cascades --------------------------------------------------------------

    /** Deletes the space with calls that run while its last pages are still to be marked. */
    private List<Ledger.Deleted> deleteSpaceWhile(Runnable... calls) throws Exception {
        store.reset();
        for (Runnable call : calls) {
            store.queueDuring(2, call);
        }
        List<Ledger.Deleted> marked = delete(ledger, SPACE, "run-2", "", Optional.of(time(200)));
        store.joinQueued();
        assertThat(marked.get(0).cascaded()).isFalse();
        assertThat(refs(marked)).startsWith(SPACE).doesNotHaveDuplicates()
                .contains(page(0), page(1), page(2), page(3), page(4), page(5), page(6), page(7));
        assertThat(store.cascades()).isEmpty();
        return marked;
    }

    @Test
    void aWriteOfARowACascadeHasStillToReachFindsItDeleted() throws Exception {
        recordSpace();
        EntityRef text = ref("text", "t5");
        record(derived(text, "1", page(5), "1"));

        List<Ledger.Deleted> marked = deleteSpaceWhile(
                () -> assertThat(status(page(4))).isEqualTo(AssetStatus.ASSET_STATUS_PENDING),
                () -> assertThat(ledger.record(asset(page(7), "2").setScope(SPACE).setObservedAt(time(150)).build(),
                        Optional.empty()).late()).isTrue(),
                () -> assertThat(ledger.markSeen(page(6), "run-3")).isFalse(),
                () -> assertThat(ledger.recordHookRun(text, HookRun.newBuilder().setResult(HookResult.HOOK_RESULT_COMPLETED)
                        .setHookId("h").setRevisionId("1")
                        .build(), 0).recorded()).isFalse(),
                () -> assertThat(ledger.record(derived(ref("text", "t4"), "1", page(4), "1").build(),
                        Optional.of(SourceGuard.newBuilder().setSource(page(4)).setRevisionId("1").build()))
                        .staleSource()).isTrue());

        assertThat(refs(marked)).contains(text).doesNotContain(ref("text", "t4"));
        assertThat(marked.stream().skip(1)).allMatch(Ledger.Deleted::cascaded).allSatisfy(deleted -> {
            assertThat(deleted.asset().getRunId()).isEqualTo("run-2");
            assertThat(deleted.asset().getObservedAt()).isEqualTo(time(200));
            assertThat(status(deleted.asset().getRef())).isEqualTo(AssetStatus.ASSET_STATUS_DELETED);
        });
        assertThat(ledger.get(ref("text", "t4"))).isEmpty();
    }

    @Test
    void aRowRecordedWhileACascadeRunsLivesAgainFromTheDelete() throws Exception {
        recordSpace();
        EntityRef added = ref("page", "p9");

        List<Ledger.Deleted> marked = deleteSpaceWhile(
                () -> record(asset(page(7), "1").setScope(SPACE).setObservedAt(time(300))),
                () -> record(asset(added, "1").setScope(SPACE)));

        assertThat(refs(marked)).contains(page(7)).doesNotContain(added);
        assertThat(status(page(7))).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
        assertThat(row(page(7)).getDeletedPosition()).isPositive().isLessThan(row(page(7)).getChangePosition());
        assertThat(ledger.revisions(page(7), 10, "").assets()).extracting(Asset::getStatus)
                .containsExactly(AssetStatus.ASSET_STATUS_PENDING, AssetStatus.ASSET_STATUS_DELETED,
                        AssetStatus.ASSET_STATUS_PENDING);
        assertThat(status(added)).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
    }

    @Test
    void theCursorOfAScopeACascadeHasStillToReachIsLeftOutOfTheCheckpoint() throws Exception {
        recordSpace();
        long begin = ledger.takePosition();
        List<EntityRef> skipped = new ArrayList<>();

        deleteSpaceWhile(() -> skipped.addAll(ledger.putCheckpoint(Checkpoint.newBuilder()
                .setConnectionId("c1").setRunId("run-3")
                .addCursors(ScopeCursor.newBuilder().setScope(page(7)).setCursor("drop"))
                .addCursors(ScopeCursor.newBuilder().setCursor("keep")).build(), begin).skippedScopes()));

        assertThat(skipped).containsExactly(page(7));
        assertThat(stored(ledger).getCursorsList()).extracting(ScopeCursor::getCursor)
                .containsExactly("keep");
    }

    @Test
    void aCascadeThatFailsPartWayIsFinishedAndAnsweredByTheNextCallOfItsConnection() {
        recordSpace();
        List<Ledger.Deleted> first = new ArrayList<>();
        store.failAfter(4);
        assertThatThrownBy(() -> ledger.delete(SPACE, "run-2", "", Optional.empty(), first::add))
                .hasMessage("the disk is full");
        store.repair();

        Asset again = record(asset(page(7), "2").setScope(SPACE));
        List<Ledger.Deleted> elsewhere = delete(ledger, ref("c2", "page", "p1"), "run-3", "", Optional.empty());
        List<Ledger.Deleted> second = delete(ledger, SPACE, "run-3", "", Optional.empty());

        assertThat(refs(first)).containsExactly(SPACE, page(0), page(1), page(2));
        assertThat(elsewhere).isEmpty();
        assertThat(refs(second)).containsExactlyInAnyOrderElementsOf(pages(3, 4, 5, 6, 7));
        assertThat(second).allMatch(Ledger.Deleted::cascaded)
                .allSatisfy(deleted -> assertThat(deleted.asset().getRunId()).isEqualTo("run-2"));
        assertThat(row(page(7))).isEqualTo(again);
        assertThat(store.cascades()).isEmpty();
    }

    @Test
    void aCascadeThatWasCutShortIsFinishedWhenTheLedgerIsOpened() {
        recordSpace();
        store.failAfter(4);
        assertThatThrownBy(() -> delete(ledger, SPACE, "run-2", "", Optional.empty()))
                .hasMessage("the disk is full");
        store.repair();
        assertThat(status(page(7))).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);

        ledger = new Ledger(store, clock, 1);

        assertThat(pages(0, 1, 2, 3, 4, 5, 6, 7)).allSatisfy(ref -> {
            assertThat(status(ref)).isEqualTo(AssetStatus.ASSET_STATUS_DELETED);
            assertThat(row(ref).getRunId()).isEqualTo("run-2");
        });
        assertThat(store.cascades()).isEmpty();
    }

    @Test
    void writesBesideACascadeEndAsTheyWouldAfterIt() throws Exception {
        for (int seed = 0; seed < 60; seed++) {
            Random random = new Random(seed);
            List<Function<Ledger, Object>> calls = new ArrayList<>();
            for (int i = 0; i < 6; i++) {
                calls.add(anyCall(random));
            }
            Ledger plain = new Ledger(new HoldingStore(openStore()), clock, 1000);
            opened.add(plain);
            HoldingStore interleavedStore = new HoldingStore(openStore());
            Ledger interleaved = new Ledger(interleavedStore, clock, 1);
            opened.add(interleaved);
            recordTree(plain, seed);
            recordTree(interleaved, seed);

            List<Ledger.Deleted> expected = delete(plain, SPACE, "run-2", "", Optional.of(time(200)));
            List<Object> after = calls.stream().map(call -> call.apply(plain)).toList();
            interleavedStore.reset();
            AtomicReferenceArray<Object> beside = new AtomicReferenceArray<>(calls.size());
            int hold = 0;
            for (int i = 0; i < calls.size(); i++) {
                int at = i;
                interleavedStore.queueDuring(hold, () -> beside.set(at, calls.get(at).apply(interleaved)));
                hold += random.nextInt(2);
            }
            List<Ledger.Deleted> marked = delete(interleaved, SPACE, "run-2", "", Optional.of(time(200)));
            interleavedStore.joinQueued();

            assertThat(refs(marked)).as("seed %s", seed).containsExactlyInAnyOrderElementsOf(refs(expected));
            assertThat(IntStream.range(0, calls.size()).mapToObj(beside::get)).as("seed %s", seed)
                    .isEqualTo(after);
            assertThat(rows(interleaved)).as("seed %s", seed).isEqualTo(rows(plain));
            assertThat(interleavedStore.cascades()).isEmpty();
        }
    }

    /** A space with folders, pages in them and texts derived from the pages, placed by a seed. */
    private static void recordTree(Ledger ledger, int seed) {
        Random random = new Random(seed);
        ledger.record(asset(SPACE, "1").build(), Optional.empty());
        ledger.record(asset(OTHER_SPACE, "1").build(), Optional.empty());
        for (int i = 0; i < 2; i++) {
            ledger.record(asset(ref("folder", "f" + i), "1").setScope(SPACE).build(), Optional.empty());
        }
        for (int i = 0; i < 4; i++) {
            EntityRef scope = List.of(SPACE, OTHER_SPACE, ref("folder", "f0"), ref("folder", "f1"))
                    .get(random.nextInt(4));
            ledger.record(asset(page(i), "1").setScope(scope).setObservedAt(time(100)).build(), Optional.empty());
            ledger.record(derived(ref("text", "t" + i), "1", page(random.nextInt(i + 1)), "1").build(),
                    Optional.empty());
        }
    }

    /** A write on one row of that tree, with what it answers. */
    private static Function<Ledger, Object> anyCall(Random random) {
        EntityRef page = page(random.nextInt(4));
        EntityRef text = ref("text", "t" + random.nextInt(4));
        EntityRef scope = List.of(SPACE, OTHER_SPACE, ref("folder", "f0"), ref("folder", "f1")).get(random.nextInt(4));
        int observedAt = random.nextBoolean() ? 150 : 250;
        return switch (random.nextInt(6)) {
            case 0 -> ledger -> recorded(ledger, asset(page, "2").setScope(scope).setObservedAt(time(observedAt)),
                    Optional.empty());
            case 1 -> ledger -> ledger.markSeen(page, "run-3");
            case 2 -> ledger -> ledger.markSeen(text, "run-3");
            case 3 -> ledger -> recorded(ledger, asset(scope, "2").setScope(OTHER_SPACE), Optional.empty());
            case 4 -> ledger -> ledger.recordHookRun(page, HookRun.newBuilder().setResult(HookResult.HOOK_RESULT_COMPLETED)
                    .setHookId("h").setRevisionId("1")
                    .build(), 0).recorded();
            default -> ledger -> recorded(ledger, derived(ref("text", "new"), "1", page, "1"),
                    Optional.of(SourceGuard.newBuilder().setSource(page).setRevisionId("1").build()));
        };
    }

    private static List<Object> recorded(Ledger ledger, Asset.Builder asset, Optional<SourceGuard> guard) {
        try {
            Ledger.Recorded recorded = ledger.record(asset.build(), guard);
            return List.of(recorded.written(), recorded.late(), recorded.staleSource());
        } catch (StatusRuntimeException refused) {
            return List.of(refused.getStatus().getCode());
        }
    }

    /** Every row, without the positions its writes were given. */
    private static List<Asset> rows(Ledger ledger) {
        return ledger.list(ListAssetsRequest.newBuilder().setPageSize(1000).build()).assets().stream()
                .map(row -> row.toBuilder().clearRowVersion().clearSeenPosition().clearChangePosition()
                        .setDeletedPosition(Math.min(1, row.getDeletedPosition())).build())
                .toList();
    }

    // ---- access ----------------------------------------------------------------

    @Test
    void aRefreshReachesEveryRowThatWasStaleWhateverIsWrittenBetweenItsPages() {
        EntityRef acl = ref("acl", "a");
        record(asset(acl, "1"));
        for (int i = 0; i < PAGES; i++) {
            record(asset(page(i), "1").setAccess(access(acl)));
        }
        Asset changed = record(asset(acl, "2"));

        Ledger.Refreshed page = ledger.refreshAccess(Optional.of(acl), "", 0, "");
        List<EntityRef> refreshed = new ArrayList<>(page.assets().stream().map(Asset::getRef).toList());
        record(asset(page(0), "2"));
        record(asset(page(5), "2"));
        record(asset(page(6), "2").setAccess(access(acl, SPACE)));
        ledger.markSeen(page(7), "run-3");
        delete(ledger, page(4), "run-3", "", Optional.empty());
        record(asset(page(8), "1").setAccess(access(acl)));
        while (!page.nextPageToken().isEmpty()) {
            page = ledger.refreshAccess(Optional.of(acl), "", 0, page.nextPageToken());
            refreshed.addAll(page.assets().stream().map(Asset::getRef).toList());
        }

        assertThat(refreshed).isEqualTo(pages(0, 1, 2, 3, 5, 7));
        assertThat(pages(0, 1, 2, 3, 5, 6, 7, 8)).allSatisfy(ref ->
                assertThat(row(ref).getAccessPosition()).isGreaterThan(changed.getChangePosition()));
    }

    @Test
    void aRefreshOfAConnectionReachesTheRowsOfEveryControlWithPagesThatMayBeEmpty() {
        for (int i = 0; i < 6; i++) {
            EntityRef acl = ref("acl", "a" + i);
            record(asset(acl, "1"));
            record(asset(page(i), "1").setAccess(access(acl)));
            record(asset(ref("c2", "page", "q" + i), "1").setAccess(access(acl)));
        }
        Asset changed = record(asset(ref("acl", "a4"), "2"));
        record(asset(ref("acl", "a2"), "2"));

        List<EntityRef> refreshed = new ArrayList<>();
        int empty = 0;
        String token = "";
        do {
            Ledger.Refreshed page = ledger.refreshAccess(Optional.empty(), "c1", 0, token);
            assertThat(page.assets()).hasSizeLessThanOrEqualTo(1);
            empty += page.assets().isEmpty() ? 1 : 0;
            page.assets().forEach(row -> refreshed.add(row.getRef()));
            token = page.nextPageToken();
        } while (!token.isEmpty());

        assertThat(refreshed).isEqualTo(pages(2, 4));
        assertThat(empty).isPositive();
        assertThat(row(ref("c2", "page", "q4")).getAccessPosition()).isLessThan(changed.getChangePosition());
        assertThat(ledger.refreshAccess(Optional.of(ref("acl", "a4")), "", 0, "").assets())
                .extracting(Asset::getRef).containsExactly(ref("c2", "page", "q4"));
    }
}
