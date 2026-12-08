package ai.pipestream.integration.catalog;

import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

/** {@link CatalogHookTest} on a catalog kept in SQLite. */
class SqliteCatalogHookTest extends CatalogHookTest {

    @TempDir
    Path directory;

    @Override
    CatalogStore openStore() throws Exception {
        return SqliteCatalogStore.open("jdbc:sqlite:" + directory.resolve("catalog.db"));
    }
}
