package ai.pipestream.integration.ledger;

import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

/** All-or-nothing calls on a ledger kept in SQLite. */
class SqliteLedgerAtomicTest extends LedgerAtomicTest {

    @TempDir
    Path directory;

    @Override
    LedgerStore openStore() throws Exception {
        return SqliteLedgerStore.open("jdbc:sqlite:" + directory.resolve("ledger.db"));
    }
}
