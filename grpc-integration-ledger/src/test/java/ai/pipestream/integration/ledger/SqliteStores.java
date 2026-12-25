package ai.pipestream.integration.ledger;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.InstantSource;

/**
 * SQLite stores for tests that read back what they wrote.
 *
 * <p>They are the stores the service opens, but a commit on them does not wait
 * until the disk has the data. Only a power cut tells the two apart, and these
 * tests commit about 17,000 times: on a disk that takes 80 ms to flush that is
 * 20 minutes of waiting. {@link SqliteLedgerDurabilityTest} shows that the
 * store the service opens does wait.
 */
final class SqliteStores {

    private SqliteStores() {
    }

    /** Opens the store in a file, creating it when it is new. */
    static SqliteLedgerStore open(Path file) throws SQLException {
        return over(DriverManager.getConnection("jdbc:sqlite:" + file));
    }

    /** Opens the store on a connection, which the store closes. */
    static SqliteLedgerStore over(Connection db) throws SQLException {
        doNotWait(db);
        SqliteLedgerStore store = SqliteLedgerStore.over(db);
        // The store has turned the wait on. SQLite refuses the change inside a transaction.
        db.setAutoCommit(true);
        doNotWait(db);
        db.setAutoCommit(false);
        return store;
    }

    private static void doNotWait(Connection db) throws SQLException {
        try (Statement statement = db.createStatement()) {
            statement.execute("PRAGMA synchronous=OFF");
        }
    }

    /** Opens a ledger on the store in a file. */
    static Ledger ledger(Path file, InstantSource clock) throws SQLException {
        return new Ledger(open(file), clock, Ledger.DEFAULT_BATCH_SIZE);
    }
}
