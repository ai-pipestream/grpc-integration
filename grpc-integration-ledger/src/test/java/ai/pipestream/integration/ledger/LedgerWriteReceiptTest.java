package ai.pipestream.integration.ledger;

import static ai.pipestream.integration.ledger.LedgerFixtures.asset;
import static ai.pipestream.integration.ledger.LedgerFixtures.reconcile;
import static ai.pipestream.integration.ledger.LedgerFixtures.ref;
import static ai.pipestream.integration.ledger.LedgerFixtures.time;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetPhase;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.WriteReceipt;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.InstantSource;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** RecordWriteReceipt, and how RecordAsset marks the echo of a stored receipt. */
class LedgerWriteReceiptTest {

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

    private Asset record(Asset.Builder asset) {
        return ledger.record(asset.build(), Optional.empty()).asset();
    }

    private static WriteReceipt receipt(EntityRef ref, String revisionId) {
        return WriteReceipt.newBuilder().setEntity(ref).setRevisionId(revisionId).setReceipt("r-" + revisionId)
                .build();
    }

    @Test
    void aReceiptIsStoredOnTheRowAndNothingElseChanges() {
        Asset before = record(asset(PAGE, "1"));

        Asset after = ledger.recordWriteReceipt(receipt(PAGE, "2"), "writeback-1");

        assertThat(after).isEqualTo(before.toBuilder().setLastWrite(receipt(PAGE, "2"))
                .setLastWriteBindingId("writeback-1").build());
        assertThat(ledger.get(PAGE)).contains(after);
        assertThat(ledger.recordWriteReceipt(receipt(PAGE, "3"), "").getLastWrite())
                .isEqualTo(receipt(PAGE, "3"));
    }

    @Test
    void theEchoOfTheWrittenRevisionIsMarkedSelfWriteAndAnotherRevisionIsNot() {
        record(asset(PAGE, "1"));
        ledger.recordWriteReceipt(receipt(PAGE, "2"), "writeback-1");

        Ledger.Recorded echo = ledger.record(asset(PAGE, "2").build(), Optional.empty());

        assertThat(echo.written()).isTrue();
        assertThat(echo.asset().getSelfWrite()).isTrue();
        assertThat(echo.asset().getLastWrite()).isEqualTo(receipt(PAGE, "2"));
        assertThat(echo.asset().getLastWriteBindingId()).isEqualTo("writeback-1");
        Asset edited = record(asset(PAGE, "3"));
        assertThat(edited.getSelfWrite()).isFalse();
        assertThat(edited.getLastWrite()).isEqualTo(receipt(PAGE, "2"));
    }

    @Test
    void aCreateKeepsARowWithTheReceiptAloneUntilTheFirstRevisionIsRecorded() {
        ledger.recordWriteReceipt(receipt(PAGE, "1"), "publish-1");

        Asset held = ledger.get(PAGE).orElseThrow();
        assertThat(held.getRevisionId()).isEmpty();
        assertThat(held.getRowVersion()).isZero();
        assertThat(ledger.list(ListAssetsRequest.newBuilder().setConnectionId("c1").build()).assets()).isEmpty();
        long begin = ledger.takePosition();
        assertThat(reconcile(ledger, "c1", "run-2", List.of("page"), Optional.empty(), begin,
                Optional.of(time(900)))).isEmpty();

        Asset first = record(asset(PAGE, "1"));

        assertThat(first.getSelfWrite()).isTrue();
        assertThat(first.getPhase()).isEqualTo(AssetPhase.ASSET_PHASE_INITIAL);
        assertThat(first.getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_PENDING);
        assertThat(first.getLastWriteBindingId()).isEqualTo("publish-1");
        assertThat(ledger.list(ListAssetsRequest.newBuilder().setConnectionId("c1").build()).assets())
                .containsExactly(first);
    }

    @Test
    void recordAssetIgnoresAReceiptOrSelfWriteTheCallerSends() {
        Asset recorded = record(asset(PAGE, "1").setLastWrite(receipt(PAGE, "1")).setLastWriteBindingId("forged")
                .setSelfWrite(true));

        assertThat(recorded.hasLastWrite()).isFalse();
        assertThat(recorded.getLastWriteBindingId()).isEmpty();
        assertThat(recorded.getSelfWrite()).isFalse();
    }

    @Test
    void aReceiptNeedsItsEntityAndRevision() {
        StatusRuntimeException noEntity = catchThrowableOfType(StatusRuntimeException.class,
                () -> ledger.recordWriteReceipt(WriteReceipt.newBuilder().setRevisionId("1").build(), ""));
        StatusRuntimeException noRevision = catchThrowableOfType(StatusRuntimeException.class,
                () -> ledger.recordWriteReceipt(WriteReceipt.newBuilder().setEntity(PAGE).build(), ""));

        assertThat(noEntity.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(noRevision.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(ledger.get(PAGE)).isEmpty();
    }
}
