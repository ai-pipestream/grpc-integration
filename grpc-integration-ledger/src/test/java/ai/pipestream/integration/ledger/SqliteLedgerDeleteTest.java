package ai.pipestream.integration.ledger;

import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.InstantSource;

/** The delete, reconcile and checkpoint rules on a ledger kept in SQLite. */
class SqliteLedgerDeleteTest extends LedgerDeleteTest {

    @TempDir
    Path directory;

    @Override
    Ledger open(InstantSource clock) throws Exception {
        return Ledger.open("jdbc:sqlite:" + directory.resolve("ledger.db"), clock, Ledger.DEFAULT_BATCH_SIZE);
    }
}
