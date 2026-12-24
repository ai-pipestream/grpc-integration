package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.AclCompleteness;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.EntityAccess;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.Lineage;
import ai.pipestream.integration.v1.ProducerKind;
import com.google.protobuf.Timestamp;

import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/** Rows and a clock the ledger tests share. */
final class LedgerFixtures {

    private LedgerFixtures() {
    }

    /** A clock that moves only when a test moves it. */
    static final class TestClock implements InstantSource {

        private Instant now = Instant.parse("2026-01-01T00:00:00Z");

        @Override
        public Instant instant() {
            return now;
        }

        void tick() {
            now = now.plusSeconds(1);
        }
    }

    static EntityRef ref(String kind, String nativeId) {
        return ref("c1", kind, nativeId);
    }

    static EntityRef ref(String connectionId, String kind, String nativeId) {
        return EntityRef.newBuilder()
                .setConnectorId("confluence")
                .setConnectionId(connectionId)
                .setKind(kind)
                .setNativeId(nativeId)
                .build();
    }

    /** A full envelope of one revision, recorded by run-1, with fingerprint {@code fp-<revision>}. */
    static Asset.Builder asset(EntityRef ref, String revisionId) {
        return Asset.newBuilder()
                .setRef(ref)
                .setRevisionId(revisionId)
                .setFingerprint("fp-" + revisionId)
                .setRunId("run-1");
    }

    /** A row derived from one source revision. */
    static Asset.Builder derived(EntityRef ref, String revisionId, EntityRef source,
            String sourceRevisionId) {
        return asset(ref, revisionId).setLineage(Lineage.newBuilder()
                .addDerivedFrom(EntityRevision.newBuilder().setRef(source).setRevisionId(sourceRevisionId))
                .setProducerKind(ProducerKind.PRODUCER_KIND_HOOK)
                .setProducerId("parse")
                .setDepth(1));
    }

    static EntityAccess access(EntityRef... controls) {
        EntityAccess.Builder access = EntityAccess.newBuilder()
                .setCompleteness(AclCompleteness.ACL_COMPLETENESS_COMPLETE);
        for (EntityRef control : controls) {
            access.addControls(control);
        }
        return access.build();
    }

    /** Deletes one row and answers every row marked. */
    static List<Ledger.Deleted> delete(Ledger ledger, EntityRef ref, String runId, String cursor,
            Optional<Timestamp> observedAt) {
        List<Ledger.Deleted> marked = new ArrayList<>();
        ledger.delete(ref, runId, cursor, observedAt, marked::add);
        return marked;
    }

    /** Reconciles some kinds and answers every row marked. */
    static List<Ledger.Deleted> reconcile(Ledger ledger, String connectionId, String runId, List<String> kinds,
            Optional<EntityRef> scope, long beginPosition, Optional<Timestamp> observedAt) {
        List<Ledger.Deleted> marked = new ArrayList<>();
        ledger.reconcile(connectionId, runId, kinds, scope, beginPosition, observedAt, marked::add);
        return marked;
    }

    static Timestamp time(long seconds) {
        return Timestamp.newBuilder().setSeconds(seconds).build();
    }

    /** The checkpoint of connection c1 with all its entries. */
    static Checkpoint stored(Ledger ledger) {
        return ledger.checkpoint("c1", List.of(), 100, "").checkpoint();
    }
}
