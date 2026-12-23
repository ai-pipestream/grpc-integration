package ai.pipestream.integration.entity;

import static ai.pipestream.integration.entity.WritingConnector.page;
import static ai.pipestream.integration.entity.WritingConnector.ref;
import static ai.pipestream.integration.entity.WritingConnector.upsert;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ConnectorRegistration;
import ai.pipestream.integration.v1.Content;
import ai.pipestream.integration.v1.DeleteAssetResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityAccess;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.Lineage;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.RecordWriteReceiptRequest;
import ai.pipestream.integration.v1.WriteReceipt;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import com.google.rpc.Code;
import java.util.List;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** EntityRecorder over a real catalog and ledger. */
class EntityRecorderTest {

    private static final Function<String, Descriptor> TYPES = name -> name.equals("google.protobuf.Timestamp")
            ? Timestamp.getDescriptor() : null;

    private CoreFixture core;
    private EntityRecorder recorder;
    private EntityRecorder.Source source;

    @BeforeEach
    void start() throws Exception {
        core = new CoreFixture(new WritingConnector(), Timestamp.getDefaultInstance(), java.time.Duration.ofSeconds(5));
        recorder = new EntityRecorder(core.catalog, core.ledgerWrite, core.payloads);
        ConnectorRegistration registration = core.catalog.listConnectors().getConnectors(0);
        source = new EntityRecorder.Source(registration, CoreFixture.CONNECTION, "run-1", Any.getDefaultInstance());
    }

    @AfterEach
    void stop() {
        core.close();
    }

    private Asset row(String kind, String nativeId) {
        return core.ledger.getAsset(GetAssetRequest.newBuilder().setRef(ref(kind, nativeId)).build()).getAsset();
    }

    @Test
    void theFingerprintLeavesOutWhatDiffersBetweenObservationsOfOneRevision() {
        Entity entity = page("P1", "v1", 5).toBuilder().addParents(ref("page", "P0"))
                .setContent(Content.newBuilder().setMediaType("text/plain").setReference("claim-1"))
                .setLineage(Lineage.newBuilder().setProducedAt(Timestamp.newBuilder().setSeconds(1))).build();
        Entity again = entity.toBuilder().setObservedAt(Timestamp.newBuilder().setSeconds(99)).setRevisionId("v2")
                .setPreviousRevisionId("v0").setSchemaFingerprint("other").putAttributes("k", "v")
                .setAccess(EntityAccess.newBuilder().addControls(ref("group", "G1")))
                .setContent(entity.getContent().toBuilder().setReference("claim-2"))
                .setLineage(Lineage.newBuilder().setProducedAt(Timestamp.newBuilder().setSeconds(2)))
                .clearParents().addParents(ref("page", "P0")).addParents(ref("space", "S1")).build();

        assertThat(Fingerprints.entity(again, TYPES)).isEqualTo(Fingerprints.entity(entity, TYPES)).hasSize(64);
        assertThat(Fingerprints.entity(entity.toBuilder().setTitle("Renamed").build(), TYPES))
                .isNotEqualTo(Fingerprints.entity(entity, TYPES));
    }

    @Test
    void thePayloadIsHashedInItsCanonicalForm() {
        Entity entity = page("P1", "v1", 5).toBuilder()
                .setPayload(Any.pack(Timestamp.newBuilder().setSeconds(5).setNanos(7).build())).build();
        Any reordered = entity.getPayload().toBuilder()
                .setValue(ByteString.copyFrom(new byte[] {0x10, 0x07, 0x08, 0x05})).build();

        assertThat(entity.getPayload().getValue()).isNotEqualTo(reordered.getValue());
        assertThat(Fingerprints.entity(entity.toBuilder().setPayload(reordered).build(), TYPES))
                .isEqualTo(Fingerprints.entity(entity, TYPES));
    }

    @Test
    void aRevisionlessEntityTakesItsFingerprintAndARecordedChangeCarriesItsRowVersion() {
        Change recorded = recorder.record(source, upsert("u1", page("P1", "", 5))).getFirst().change();

        Entity entity = recorded.getEntity();
        assertThat(entity.getFingerprint()).hasSize(64);
        assertThat(entity.getRevisionId()).isEqualTo(entity.getFingerprint());
        assertThat(entity.getSchemaFingerprint()).isEqualTo(source.registration().getSchemaFingerprint());
        assertThat(recorded.getRowVersion()).isPositive();
        Asset row = row("page", "P1");
        assertThat(row.getRevisionId()).isEqualTo(entity.getRevisionId());
        assertThat(row.getScope()).isEqualTo(ref("space", "S1"));
        assertThat(row.getRunId()).isEqualTo("run-1");
        assertThat(row.getCursor()).isEqualTo("c-u1");

        Change replay = recorder.record(source, upsert("u2", page("P1", "", 5))).getFirst().change();
        assertThat(replay.getRowVersion()).isZero();
        assertThat(replay.getEntity().getRevisionId()).isEqualTo(entity.getRevisionId());
    }

    @Test
    void theSameRevisionWithOtherContentIsRefusedAsARevisionConflict() {
        recorder.record(source, upsert("u1", page("P1", "v1", 5)));

        assertThatThrownBy(() -> recorder.record(source, upsert("u2", page("P1", "v1", 6))))
                .isInstanceOfSatisfying(EntityRecorder.RefusedEntity.class, refused -> {
                    assertThat(refused.error().getRef()).isEqualTo(ref("page", "P1"));
                    assertThat(refused.error().getStatus().getCode()).isEqualTo(Code.FAILED_PRECONDITION_VALUE);
                });
        assertThat(row("page", "P1").getRevisionId()).isEqualTo("v1");
    }

    @Test
    void anEntityThatBreaksTheRulesOfItsKindIsRefusedAndNothingIsRecorded() {
        Entity good = page("P1", "v1", 5);
        List<Entity> broken = List.of(
                good.toBuilder().setRef(good.getRef().toBuilder().setConnectionId("conn-2")).build(),
                good.toBuilder().setRef(good.getRef().toBuilder().setKind("blog")).build(),
                good.toBuilder().clearObservedAt().build(),
                good.toBuilder().clearScope().build(),
                good.toBuilder().setPayload(Any.pack(Duration.getDefaultInstance())).build(),
                good.toBuilder().setLineage(Lineage.newBuilder().setDepth(1)).build(),
                good.toBuilder().clearPayload().build());
        for (Entity entity : broken) {
            assertThatThrownBy(() -> recorder.record(source, upsert("u1", entity)))
                    .isInstanceOfSatisfying(EntityRecorder.RefusedEntity.class, refused -> assertThat(
                            refused.error().getStatus().getCode()).isEqualTo(Code.INVALID_ARGUMENT_VALUE));
        }
        Entity space = Entity.newBuilder().setRef(ref("space", "S1")).setObservedAt(WritingConnector.READ_AT)
                .setScope(ref("space", "S0")).setPayload(Any.pack(Timestamp.getDefaultInstance())).build();
        assertThatThrownBy(() -> recorder.record(source, upsert("u1", space)))
                .isInstanceOf(EntityRecorder.RefusedEntity.class).hasMessageContaining("is not scoped");
        assertThatThrownBy(() -> recorder.record(source, upsert("u1", good).toBuilder().clearOccurredAt().build()))
                .isInstanceOf(EntityRecorder.RefusedEntity.class).hasMessageContaining("occurred_at");
        assertThat(core.ledger.listAssets(ListAssetsRequest.newBuilder()
                .setConnectionId(CoreFixture.CONNECTION).build()).getAssetsList()).isEmpty();
    }

    @Test
    void newAccessOnTheRecordedRevisionIsAnAccessOnlyChange() {
        recorder.record(source, upsert("u1", page("P1", "v1", 5)));

        Change recorded = recorder.record(source, upsert("u2", page("P1", "v1", 5).toBuilder()
                .setAccess(EntityAccess.newBuilder().addControls(ref("group", "G1"))).build())).getFirst().change();

        assertThat(recorded.getAccessOnly()).isTrue();
        assertThat(recorded.getSelfWrite()).isFalse();
        assertThat(recorded.getRowVersion()).isEqualTo(row("page", "P1").getRowVersion());
    }

    @Test
    void theEchoOfAStoredReceiptIsASelfWrite() {
        recorder.receipt(source, WriteReceipt.newBuilder().setEntity(ref("page", "P1")).setRevisionId("w1").build());

        Change echo = recorder.record(source, upsert("u1", page("P1", "w1", 5))).getFirst().change();
        Change other = recorder.record(source, upsert("u2", page("P1", "v2", 6))).getFirst().change();

        assertThat(echo.getSelfWrite()).isTrue();
        assertThat(other.getSelfWrite()).isFalse();
    }

    @Test
    void aReceiptWithNoRevisionIsNotStoredAndAReceiptOfAnotherConnectionFails() {
        recorder.receipt(source, WriteReceipt.newBuilder().setEntity(ref("page", "P1")).build());
        assertThatThrownBy(() -> row("page", "P1")).hasMessageContaining("NOT_FOUND");

        assertThatThrownBy(() -> recorder.receipt(source, WriteReceipt.newBuilder().setRevisionId("w1")
                .setEntity(ref("page", "P1").toBuilder().setConnectionId("conn-2")).build()))
                .hasMessageContaining("INTERNAL");
        assertThat(core.ledgerWrite.recordWriteReceipt(RecordWriteReceiptRequest.newBuilder()
                .setReceipt(WriteReceipt.newBuilder().setEntity(ref("page", "P1")).setRevisionId("w1")).build())
                .getAsset().getLastWrite().getRevisionId()).isEqualTo("w1");
    }

    @Test
    void aDeleteIsRecordedWithTheRowsItCascadesTo() {
        Entity space = Entity.newBuilder().setRef(ref("space", "S1")).setObservedAt(WritingConnector.READ_AT)
                .setPayload(Any.pack(Timestamp.getDefaultInstance())).build();
        recorder.record(source, upsert("u1", space));
        recorder.record(source, upsert("u2", page("P1", "v1", 5)));

        List<Change> deleted = recorder.record(source, Change.newBuilder().setChangeId("d1")
                .setOperation(ChangeOperation.CHANGE_OPERATION_DELETE).setEntity(Entity.newBuilder()
                        .setRef(ref("space", "S1"))).setOccurredAt(Timestamp.newBuilder().setSeconds(1_900_000_000L))
                .build()).stream().map(EntityRecorder.Recorded::change).toList();

        assertThat(deleted).extracting(change -> change.getEntity().getRef().getNativeId())
                .containsExactly("S1", "P1");
        assertThat(deleted.get(0).getChangeId()).isEqualTo("d1");
        assertThat(deleted.get(1).getChangeId()).startsWith("d1/");
        assertThat(deleted).allSatisfy(change -> assertThat(change.getRowVersion()).isPositive());
    }

    @Test
    void aPartialEnvelopeCarriesTheFingerprintOfItsOptions() {
        EntityRecorder.Source withOptions = new EntityRecorder.Source(source.registration(), CoreFixture.CONNECTION,
                "run-1", Any.pack(Duration.newBuilder().setSeconds(3).build()));

        Change partial = recorder.record(withOptions, upsert("u1", page("P1", "v1", 5).toBuilder().setPartial(true)
                .build())).getFirst().change();
        Change full = recorder.record(withOptions, upsert("u2", page("P2", "v1", 5))).getFirst().change();

        assertThat(partial.getEntity().getOptionsFingerprint()).hasSize(64);
        assertThat(full.getEntity().getOptionsFingerprint()).isEmpty();
    }

    private static Entity group(String nativeId, String revision) {
        return Entity.newBuilder().setRef(ref("group", nativeId)).setRevisionId(revision)
                .setObservedAt(WritingConnector.READ_AT).setPayload(Any.pack(Timestamp.getDefaultInstance())).build();
    }

    @Test
    void theEnvelopeOfEveryWrittenRowIsKeptWithTheAccessTheRowHoldsAndADeleteRemovesIt() {
        recorder.record(source, upsert("u1", page("P1", "v1", 5).toBuilder()
                .setAccess(EntityAccess.newBuilder().addControls(ref("group", "G1"))).build()));
        String assetId = row("page", "P1").getAssetId();
        assertThat(core.payloads.get(assetId).orElseThrow().getPayload())
                .isEqualTo(Any.pack(Timestamp.newBuilder().setSeconds(5).build()));

        recorder.record(source, upsert("u2", page("P1", "v1", 5).toBuilder().setPartial(true)
                .setAccess(EntityAccess.newBuilder().addControls(ref("group", "G2"))).build()));

        Entity kept = core.payloads.get(assetId).orElseThrow();
        assertThat(kept.getPartial()).isFalse();
        assertThat(kept.getAccess().getControlsList()).containsExactly(ref("group", "G2"));

        recorder.record(source, Change.newBuilder().setChangeId("d1")
                .setOperation(ChangeOperation.CHANGE_OPERATION_DELETE)
                .setEntity(Entity.newBuilder().setRef(ref("page", "P1")))
                .setOccurredAt(Timestamp.newBuilder().setSeconds(1_900_000_000L)).build());
        assertThat(core.payloads.get(assetId)).isEmpty();
    }

    @Test
    void aNewRevisionOrADeleteOfAnAccessControlRefreshesTheRowsItGuards() {
        recorder.record(source, upsert("g1", group("G1", "r1")));
        recorder.record(source, upsert("u1", page("P1", "v1", 5).toBuilder()
                .setAccess(EntityAccess.newBuilder().addControls(ref("group", "G1"))).build()));
        Asset before = row("page", "P1");

        recorder.record(source, upsert("g2", group("G1", "r2")));
        Asset refreshed = row("page", "P1");

        assertThat(refreshed.getRowVersion()).isGreaterThan(before.getRowVersion());
        assertThat(refreshed.getChangePosition()).isEqualTo(before.getChangePosition());

        recorder.record(source, Change.newBuilder().setChangeId("d1")
                .setOperation(ChangeOperation.CHANGE_OPERATION_DELETE)
                .setEntity(Entity.newBuilder().setRef(ref("group", "G1")))
                .setOccurredAt(Timestamp.newBuilder().setSeconds(1_900_000_000L)).build());
        assertThat(row("page", "P1").getRowVersion()).isGreaterThan(refreshed.getRowVersion());
    }

    private Change guardedPage(String nativeId, String group) {
        return upsert("u" + nativeId, page(nativeId, "v1", 5).toBuilder()
                .setAccess(EntityAccess.newBuilder().addControls(ref("group", group))).build());
    }

    private static Change deleteOf(String kind, String nativeId) {
        return Change.newBuilder().setChangeId("d-" + nativeId)
                .setOperation(ChangeOperation.CHANGE_OPERATION_DELETE)
                .setEntity(Entity.newBuilder().setRef(ref(kind, nativeId)))
                .setOccurredAt(Timestamp.newBuilder().setSeconds(1_900_000_000L)).build();
    }

    @Test
    void aDeleteThatFailsPartWayRefreshesTheRowsTheControlsMarkedByThenGuard() {
        recorder.record(source, upsert("g1", group("G1", "r1")));
        recorder.record(source, guardedPage("P1", "G1"));
        Asset before = row("page", "P1");
        core.failingLedgerWrite = "DeleteAsset";
        core.answersBeforeFailure = 1;

        assertThatThrownBy(() -> recorder.record(source, deleteOf("group", "G1")))
                .hasMessageContaining("ledger refused DeleteAsset");

        assertThat(row("group", "G1").hasDeletedAt()).isTrue();
        assertThat(row("page", "P1").getRowVersion()).isGreaterThan(before.getRowVersion());
    }

    @Test
    void aRowRecordedAgainBeforeADeletesCascadeIsAnsweredKeepsItsEnvelope() {
        recorder.record(source, upsert("u1", Entity.newBuilder().setRef(ref("space", "S1")).setRevisionId("r1")
                .setObservedAt(WritingConnector.READ_AT).setPayload(Any.pack(Timestamp.getDefaultInstance()))
                .build()));
        recorder.record(source, upsert("u2", page("P1", "v1", 5)));
        recorder.record(source, upsert("u3", page("P2", "v1", 5)));
        Entity again = page("P1", "v2", 6).toBuilder()
                .setObservedAt(Timestamp.newBuilder().setSeconds(1_900_000_001L)).build();
        core.beforeLedgerAnswer = message -> {
            if (message instanceof DeleteAssetResponse deleted
                    && deleted.getAsset().getRef().equals(ref("page", "P1"))) {
                recorder.record(source, upsert("u4", again));
            }
        };

        List<EntityRecorder.Recorded> marked = recorder.record(source, deleteOf("space", "S1"));

        assertThat(marked).extracting(recorded -> recorded.change().getEntity().getRef().getNativeId())
                .containsExactly("S1", "P1", "P2");
        assertThat(row("page", "P1").hasDeletedAt()).isFalse();
        assertThat(core.payloads.get(row("page", "P1").getAssetId()).orElseThrow().getPayload())
                .isEqualTo(again.getPayload());
        assertThat(core.payloads.get(row("page", "P2").getAssetId())).isEmpty();
    }

    @Test
    void everyRowAControlGuardsIsRefreshedWhateverTheBatchSizeOfTheLedger() throws Exception {
        try (CoreFixture small = new CoreFixture(new WritingConnector(), 1)) {
            EntityRecorder batched = new EntityRecorder(small.catalog, small.ledgerWrite, small.payloads);
            batched.record(source, upsert("g1", group("G1", "r1")));
            for (int i = 0; i < 4; i++) {
                batched.record(source, guardedPage("P" + i, "G1"));
            }

            long changed = batched.record(source, upsert("g2", group("G1", "r2"))).getFirst().row().getChangePosition();

            for (int i = 0; i < 4; i++) {
                assertThat(small.ledger.getAsset(GetAssetRequest.newBuilder().setRef(ref("page", "P" + i)).build())
                        .getAsset().getAccessPosition()).isGreaterThan(changed);
            }
        }
    }
}
