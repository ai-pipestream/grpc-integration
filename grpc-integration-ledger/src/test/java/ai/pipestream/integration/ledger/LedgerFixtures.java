package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.AclCompleteness;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.EntityAccess;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.Lineage;
import ai.pipestream.integration.v1.ProducerKind;
import com.google.protobuf.Timestamp;

import java.time.Instant;
import java.time.InstantSource;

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

    static Timestamp time(long seconds) {
        return Timestamp.newBuilder().setSeconds(seconds).build();
    }
}
