package ai.pipestream.integration.catalog;

import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

/** {@link CatalogConnectionTest} on a catalog kept in SQLite. */
class SqliteCatalogConnectionTest extends CatalogConnectionTest {

    @TempDir
    Path directory;

    @Override
    CatalogStore openStore() throws Exception {
        return SqliteCatalogStore.open("jdbc:sqlite:" + directory.resolve("catalog.db"));
    }
}
