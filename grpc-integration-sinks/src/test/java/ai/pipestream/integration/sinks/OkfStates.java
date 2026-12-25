package ai.pipestream.integration.sinks;

import static ai.pipestream.integration.sinks.SinkTestSupport.seal;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * OKF sink databases for tests that read back what they wrote.
 *
 * <p>They are the databases the sink opens, but a commit on them does not wait
 * until the disk has the data. Only a power cut tells the two apart, and six
 * deliveries, one of them of 5 MB, wait about 14 times: on a busy disk that
 * took longer than the 10 seconds a test gives them.
 * {@link OkfStateDurabilityTest} shows that the database the sink opens does
 * wait.
 */
final class OkfStates {

    private OkfStates() {
    }

    /** Opens the state in a file, creating it when it is new. */
    static OkfState open(Path file) throws SQLException {
        String url = "jdbc:sqlite:" + file;
        Connection db = OkfState.connect(url);
        OkfState state = OkfState.over(db, url, seal());
        // SQLite refuses the change inside a transaction.
        db.setAutoCommit(true);
        try (Statement statement = db.createStatement()) {
            statement.execute("PRAGMA synchronous=OFF");
        }
        db.setAutoCommit(false);
        return state;
    }
}
