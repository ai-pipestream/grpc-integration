package ai.pipestream.integration.sinks;

import static ai.pipestream.integration.sinks.SinkTestSupport.seal;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** What keeps an accepted delivery through a power cut. */
class OkfStateDurabilityTest {

    /** {@code PRAGMA synchronous} answers 2 for FULL: every commit waits until the disk has the log. */
    private static final String FULL = "2";

    @TempDir
    Path directory;

    @Test
    void aCommitWaitsUntilTheDiskHasIt() throws Exception {
        String url = "jdbc:sqlite:" + directory.resolve("okf.db");
        Connection db = OkfState.connect(url);
        OkfState state = OkfState.over(db, url, seal());
        try {
            assertThat(setting(db, "journal_mode")).isEqualTo("wal");
            assertThat(setting(db, "synchronous")).isEqualTo(FULL);
        } finally {
            state.close();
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
