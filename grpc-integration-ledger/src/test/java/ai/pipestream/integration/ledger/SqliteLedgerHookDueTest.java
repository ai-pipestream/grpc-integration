package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.HookResult;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static ai.pipestream.integration.ledger.LedgerFixtures.asset;
import static ai.pipestream.integration.ledger.LedgerFixtures.ref;
import static org.assertj.core.api.Assertions.assertThat;

/** What a POST hook has still to run on, on a ledger kept in SQLite and across a restart. */
class SqliteLedgerHookDueTest extends LedgerHookDueTest {

    @TempDir
    Path directory;

    @Override
    LedgerStore openStore() throws Exception {
        return SqliteLedgerStore.open("jdbc:sqlite:" + directory.resolve("ledger.db"));
    }

    @Test
    void afterARestartTheRowsTheHookHadNotEndedOnAreDueAndNoOtherIsExamined() throws Exception {
        for (int i = 0; i < 5; i++) {
            ran(record(asset(ref("page", "p" + i), "1")), HookResult.HOOK_RESULT_COMPLETED);
        }
        Asset left = record(asset(ref("page", "left"), "1"));
        assertThat(due()).containsExactly(left.getRef());

        reopen();

        assertThat(due()).containsExactly(left.getRef());
        assertThat(examined()).isEqualTo(1);
    }
}
