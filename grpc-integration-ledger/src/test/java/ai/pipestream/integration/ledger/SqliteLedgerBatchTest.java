package ai.pipestream.integration.ledger;

import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

/** Writes between the batches of a call on a ledger kept in SQLite. */
class SqliteLedgerBatchTest extends LedgerBatchTest {

    @TempDir
    Path directory;

    private int stores;

    @Override
    LedgerStore openStore() throws Exception {
        return SqliteLedgerStore.open("jdbc:sqlite:" + directory.resolve("ledger" + stores++ + ".db"));
    }
}
