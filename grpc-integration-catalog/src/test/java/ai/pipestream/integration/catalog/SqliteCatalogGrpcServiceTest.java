package ai.pipestream.integration.catalog;

import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

/** {@link CatalogGrpcServiceTest} on a catalog kept in SQLite. */
class SqliteCatalogGrpcServiceTest extends CatalogGrpcServiceTest {

    @TempDir
    Path directory;

    @Override
    CatalogStore openStore() throws Exception {
        return SqliteCatalogStore.open("jdbc:sqlite:" + directory.resolve("catalog.db"));
    }
}
