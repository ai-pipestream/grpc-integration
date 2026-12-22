package ai.pipestream.output.filesystem;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.output.OutputObject;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FilesystemOutputStoreTest {

    private static final String TEXT = "text/plain";

    @TempDir
    Path dir;

    private Path root;
    private FilesystemOutputStore store;

    @BeforeEach
    void open() throws Exception {
        root = dir.resolve("out");
        store = FilesystemOutputStore.open(root);
    }

    private static OutputObject object(String key, String text) {
        return OutputObject.of(key, text.getBytes(StandardCharsets.UTF_8), TEXT);
    }

    private List<Path> partials() throws IOException {
        Path partial = root.resolve(FilesystemOutputStore.PARTIAL_DIRECTORY);
        if (!Files.exists(partial)) {
            return List.of();
        }
        try (Stream<Path> files = Files.list(partial)) {
            return files.toList();
        }
    }

    @Test
    void writesUnderItsDirectory() throws Exception {
        store.put(object("ENG/pages/200.pb", "hi"));
        store.put(object("ENG/pages/200.pb", "again"));

        assertThat(Files.readString(root.resolve("ENG/pages/200.pb"))).isEqualTo("again");
        assertThat(partials()).isEmpty();
    }

    @Test
    void aReaderSeesTheOldObjectUntilTheNewOneIsWhole() throws Exception {
        Path target = root.resolve("bundle.zip");
        store.put(object("bundle.zip", "old"));

        store.put(new OutputObject("bundle.zip", out -> {
            out.write("new, ".getBytes(StandardCharsets.UTF_8));
            out.flush();
            assertThat(Files.readString(target)).isEqualTo("old");
            assertThat(partials()).hasSize(1);
            out.write("whole".getBytes(StandardCharsets.UTF_8));
        }, TEXT));

        assertThat(Files.readString(target)).isEqualTo("new, whole");
    }

    @Test
    void aFailedWriteLeavesTheOldObjectAndNoPartialFile() throws Exception {
        store.put(object("bundle.zip", "old"));

        assertThatThrownBy(() -> store.put(new OutputObject("bundle.zip", out -> {
            out.write(new byte[200_000]);
            throw new IOException("the source broke");
        }, TEXT))).isInstanceOf(IOException.class).hasMessage("the source broke");

        assertThat(Files.readString(root.resolve("bundle.zip"))).isEqualTo("old");
        assertThat(partials()).isEmpty();
    }

    @Test
    void openingRemovesWhatAStoppedWriterLeft() throws Exception {
        Path partial = Files.createDirectories(root.resolve(FilesystemOutputStore.PARTIAL_DIRECTORY));
        Path abandoned = Files.writeString(partial.resolve("abandoned"), "half");
        Files.setLastModifiedTime(abandoned, FileTime.from(Instant.now().minus(FilesystemOutputStore.ABANDONED)
                .minusSeconds(60)));
        Path underWay = Files.writeString(partial.resolve("under-way"), "half");

        FilesystemOutputStore.open(root);

        assertThat(abandoned).doesNotExist();
        assertThat(underWay).exists();
    }

    @Test
    void deletesAnObjectAndIgnoresAMissingOne() throws Exception {
        store.put(object("a/b.md", "x"));

        store.delete("a/b.md");
        store.delete("a/b.md");

        assertThat(root.resolve("a/b.md")).doesNotExist();
    }

    @Test
    void refusesKeysItCannotHold() {
        assertThatThrownBy(() -> store.requireKey("a/" + "x".repeat(253) + ".md"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("255 bytes");
        assertThatThrownBy(() -> store.requireKey("a/\0.md")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.delete("../out2/a")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.put(object(".partial/a", "x"))).isInstanceOf(IllegalArgumentException.class);
        store.requireKey("a/" + "x".repeat(252) + ".md");
    }
}
