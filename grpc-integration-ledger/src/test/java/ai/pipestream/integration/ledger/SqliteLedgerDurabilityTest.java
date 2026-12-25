package ai.pipestream.integration.ledger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static org.assertj.core.api.Assertions.assertThat;

/** What keeps a recorded row through a power cut. */
class SqliteLedgerDurabilityTest {

    /** {@code PRAGMA synchronous} answers 2 for FULL: every commit waits until the disk has the log. */
    private static final String FULL = "2";

    @TempDir
    Path directory;

    @Test
    void aCommitWaitsUntilTheDiskHasIt() throws Exception {
        Connection db = DriverManager.getConnection("jdbc:sqlite:" + directory.resolve("ledger.db"));
        SqliteLedgerStore store = SqliteLedgerStore.over(db);
        try {
            assertThat(setting(db, "journal_mode")).isEqualTo("wal");
            assertThat(setting(db, "synchronous")).isEqualTo(FULL);
        } finally {
            store.close();
        }
    }

    private static String setting(Connection db, String name) throws SQLException {
        try (Statement statement = db.createStatement();
                ResultSet result = statement.executeQuery("PRAGMA " + name)) {
            assertThat(result.next()).as(name).isTrue();
            return result.getString(1);
        }
    }
}
