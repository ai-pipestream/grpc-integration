package ai.pipestream.integration.catalog;

import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

/** {@link CatalogConnectorTest} on a catalog kept in SQLite. */
class SqliteCatalogConnectorTest extends CatalogConnectorTest {

    @TempDir
    Path directory;

    @Override
    CatalogStore openStore() throws Exception {
        return SqliteCatalogStore.open("jdbc:sqlite:" + directory.resolve("catalog.db"));
    }
}
