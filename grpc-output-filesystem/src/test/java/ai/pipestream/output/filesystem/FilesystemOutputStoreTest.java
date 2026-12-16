package ai.pipestream.output.filesystem;

import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.output.OutputObject;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FilesystemOutputStoreTest {

    @Test
    void writesUnderItsDirectory(@TempDir Path dir) throws Exception {
        FilesystemOutputStore store = FilesystemOutputStore.open(dir.resolve("out"));
        store.put(OutputObject.of("ENG/pages/200.pb", "hi".getBytes(), "application/x-protobuf"));

        assertThat(Files.readString(dir.resolve("out/ENG/pages/200.pb"))).isEqualTo("hi");
    }
}
