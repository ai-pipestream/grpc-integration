package ai.pipestream.integration.ledger;

import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

/** The same bounds on a ledger kept in SQLite. */
class SqliteLedgerHoldTest extends LedgerHoldTest {

    @TempDir
    Path directory;

    @Override
    LedgerStore openStore() throws Exception {
        return SqliteLedgerStore.open("jdbc:sqlite:" + directory.resolve("ledger.db"));
    }
}
