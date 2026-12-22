package ai.pipestream.integration.ledger;

import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

/** The delivery volume test on a ledger kept in SQLite. */
class SqliteLedgerDeliveryVolumeTest extends LedgerDeliveryVolumeTest {

    @TempDir
    Path directory;

    @Override
    LedgerStore openStore() throws Exception {
        return SqliteLedgerStore.open("jdbc:sqlite:" + directory.resolve("ledger.db"));
    }

    @Override
    int writes() {
        return 200;
    }
}
