package ai.pipestream.integration.ledger;

import java.time.InstantSource;

/** The delete, reconcile and checkpoint rules when every call takes several batches. */
class LedgerDeleteInBatchesTest extends LedgerDeleteTest {

    @Override
    Ledger open(InstantSource clock) throws Exception {
        return new Ledger(new MemoryLedgerStore(), clock, 2);
    }
}
