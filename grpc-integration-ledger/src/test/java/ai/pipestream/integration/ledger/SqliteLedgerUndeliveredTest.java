package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static ai.pipestream.integration.ledger.LedgerFixtures.ref;
import static org.assertj.core.api.Assertions.assertThat;

/** The undelivered read on a ledger kept in SQLite, and across a restart. */
class SqliteLedgerUndeliveredTest extends LedgerUndeliveredTest {

    @TempDir
    Path directory;

    @Override
    LedgerStore openStore() throws Exception {
        return SqliteLedgerStore.open("jdbc:sqlite:" + directory.resolve("ledger.db"));
    }

    @Test
    void afterARestartAReadStartsFromTheStoredMarkAndExaminesNoRowAgain() throws Exception {
        List<Asset> rows = new ArrayList<>();
        for (int i = 0; i < 30; i++) {
            rows.add(recorded(ref("page", "p" + i), "1"));
        }
        rows.subList(0, 28).forEach(row -> delivered(row, "b1"));
        assertThat(dueFor("b1")).containsExactly(rows.get(28).getRef(), rows.get(29).getRef());

        reopen();

        assertThat(dueFor("b1")).containsExactly(rows.get(28).getRef(), rows.get(29).getRef());
        assertThat(store().examined).isEqualTo(2);
        assertThat(store().listed).isZero();

        rows.subList(28, 30).forEach(row -> delivered(row, "b1"));
        assertThat(dueFor("b1")).isEmpty();
        reopen();

        assertThat(dueFor("b1")).isEmpty();
        assertThat(store().examined).isZero();
    }
}
