package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.Lineage;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ListAssetsResponse;
import ai.pipestream.integration.v1.SourceGuard;
import com.google.protobuf.Timestamp;
import java.time.Instant;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Applies the supersede rule of a producer (a hook, a mapping or a
 * projection): the live rows it derived from a source entity that its run on
 * the entity's current revision did not emit again are deleted, with the
 * rows derived from them.
 */
final class Supersedes {

    private final LedgerServiceGrpc.LedgerServiceBlockingStub ledger;
    private final EntityRecorder recorder;

    /**
     * Creates the rule.
     *
     * @param ledger reads the source row and lists the producer's outputs
     * @param recorder records the tombstones
     */
    Supersedes(LedgerServiceGrpc.LedgerServiceBlockingStub ledger, EntityRecorder recorder) {
        this.ledger = ledger;
        this.recorder = recorder;
    }

    /**
     * True while a source row is live at the revision a producer ran on.
     *
     * @param guard the source as it was when the producer started
     * @return whether the row still holds that revision
     */
    boolean current(SourceGuard guard) {
        Asset row = ledger.getAsset(GetAssetRequest.newBuilder().setRef(guard.getSource()).build()).getAsset();
        return !row.hasDeletedAt() && row.getRevisionId().equals(guard.getRevisionId());
    }

    /**
     * Tombstones the live outputs of a producer derived from one source
     * entity that a run did not emit.
     *
     * @param runId the run recorded on the rows
     * @param produced the lineage of the run's outputs: its one source revision and its producer
     * @param emitted the asset ids of the rows the run emitted
     * @param changes takes each tombstone as recorded, and one change per row a delete cascaded to
     * @return how many outputs of the producer were tombstoned
     * @throws io.grpc.StatusRuntimeException when the ledger fails
     */
    int run(String runId, Lineage produced, Set<String> emitted, Consumer<Change> changes) {
        EntityRef source = produced.getDerivedFrom(0).getRef();
        int tombstoned = 0;
        String token = "";
        do {
            ListAssetsResponse page = ledger.listAssets(ListAssetsRequest.newBuilder()
                    .setConnectionId(source.getConnectionId()).setDerivedFrom(source)
                    .setProducerId(produced.getProducerId()).setPageToken(token).build());
            for (Asset row : page.getAssetsList()) {
                if (!row.hasDeletedAt() && !emitted.contains(row.getAssetId())) {
                    tombstone(runId, produced, row, changes);
                    tombstoned++;
                }
            }
            token = page.getNextPageToken();
        } while (!token.isEmpty());
        return tombstoned;
    }

    private void tombstone(String runId, Lineage produced, Asset row, Consumer<Change> changes) {
        Instant now = Instant.now();
        Timestamp at = Timestamp.newBuilder().setSeconds(now.getEpochSecond()).setNanos(now.getNano()).build();
        Change tombstone = Change.newBuilder().setChangeId(runId + "/supersede/" + row.getAssetId())
                .setOperation(ChangeOperation.CHANGE_OPERATION_DELETE).setSource(ChangeSource.CHANGE_SOURCE_DERIVED)
                .setOccurredAt(at).setEntity(Entity.newBuilder().setRef(row.getRef())
                        .setLineage(produced.toBuilder().setProducedAt(at).setDepth(row.getLineage().getDepth())))
                .build();
        recorder.supersede(runId, tombstone).forEach(marked -> changes.accept(marked.change()));
    }
}
