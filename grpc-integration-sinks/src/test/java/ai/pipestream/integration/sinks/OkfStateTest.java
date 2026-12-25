package ai.pipestream.integration.sinks;

import static ai.pipestream.integration.sinks.SinkTestSupport.ref;
import static ai.pipestream.integration.sinks.SinkTestSupport.seal;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.integration.catalog.AesGcmSeal;
import ai.pipestream.integration.sinks.v1.FilesystemSinkSettings;
import ai.pipestream.integration.sinks.v1.OkfArchives;
import ai.pipestream.integration.sinks.v1.OkfSinkSecrets;
import ai.pipestream.integration.sinks.v1.OkfSinkSettings;
import ai.pipestream.integration.sinks.v1.S3SinkSecrets;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.okf.CatalogEntry;
import ai.pipestream.okf.KnowledgeBundle.Archive;
import ai.pipestream.okf.MeasuredContent;
import ai.pipestream.okf.v1.OkfConcept;
import ai.pipestream.okf.v1.OkfEntry;
import com.google.protobuf.Duration;
import io.grpc.Status;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** What the OKF sink keeps in its database. */
class OkfStateTest {

    private static final OkfBundleId BUNDLE = new OkfBundleId("b1", "fake", "conn-1");
    private static final OkfBinding BINDING = new OkfBinding(OkfSinkSettings.newBuilder()
            .setFilesystem(FilesystemSinkSettings.newBuilder().setDirectory("/out")).build(),
            OkfSinkSecrets.newBuilder().setS3(S3SinkSecrets.newBuilder().setSecretAccessKey("open-sesame")).build());
    private static final Instant AT = Instant.parse("2026-12-16T12:00:00.123456789Z");
    private static final EntityRef P1 = ref("page", "P1");
    private static final EntityRef P2 = ref("page", "P2");

    @TempDir
    Path root;

    private OkfState state;

    @BeforeEach
    void open() throws Exception {
        state = OkfStates.open(file());
    }

    @AfterEach
    void close() {
        state.close();
    }

    private Path file() {
        return root.resolve("okf.db");
    }

    private String url() {
        return "jdbc:sqlite:" + file();
    }

    private static OkfEntry entry(String path, String title) {
        return OkfEntry.newBuilder().setPath(path).setKind("page").setTargetUri("https://example.invalid/")
                .setMediaType("text/html").setConcept(OkfConcept.newBuilder().setType("Page").setTitle(title)).build();
    }

    private boolean keep(EntityRef ref, String path, String title) throws Exception {
        return state.keep(BUNDLE, BINDING, ref, entry(path, title), false, null);
    }

    private static List<String> titles(OkfSnapshot snapshot) throws IOException {
        List<String> titles = new ArrayList<>();
        snapshot.entries(entry -> titles.add(entry.title()));
        return titles;
    }

    private static List<String> changed(OkfSnapshot snapshot) throws IOException {
        List<String> paths = new ArrayList<>();
        snapshot.changed(entry -> paths.add(entry.path()));
        return paths;
    }

    private static List<String> removed(OkfSnapshot snapshot) throws IOException {
        List<String> paths = new ArrayList<>();
        snapshot.removed(paths::add);
        return paths;
    }

    private long count(String sql) throws SQLException {
        try (Connection db = DriverManager.getConnection(url());
                ResultSet found = db.createStatement().executeQuery(sql)) {
            found.next();
            return found.getLong(1);
        }
    }

    @Test
    void theLatestEntryOfEachEntityOutlivesTheProcess() throws Exception {
        keep(P1, "pages/P1.md", "first");
        keep(P1, "pages/P1.md", "second");
        keep(P2, "pages/P2.md", "other");
        state.close();

        state = OkfStates.open(file());

        assertThat(state.unwritten()).containsExactly(Map.entry(BUNDLE, BINDING));
        try (OkfSnapshot snapshot = state.snapshot(BUNDLE)) {
            assertThat(titles(snapshot)).containsExactly("second", "other");
            assertThat(snapshot.count()).isEqualTo(2);
            assertThat(snapshot.binding()).isEqualTo(BINDING);
        }
    }

    @Test
    void aBundleKnowsWhatOfItIsNotWritten() throws Exception {
        keep(P1, "pages/P1.md", "P1");
        keep(P2, "pages/P2.md", "P2");
        try (OkfSnapshot snapshot = state.snapshot(BUNDLE)) {
            assertThat(changed(snapshot)).containsExactlyInAnyOrder("pages/P1.md", "pages/P2.md");
            state.treeWritten(snapshot);
            assertThat(state.unwritten()).containsOnlyKeys(BUNDLE);
            keep(P2, "pages/P2.md", "P2 again");
            assertThat(titles(snapshot)).as("as it was when it was taken").containsExactly("P1", "P2");
            state.written(snapshot, AT);
        }

        assertThat(state.unwritten()).as("what changed after the snapshot").containsOnlyKeys(BUNDLE);
        try (OkfSnapshot snapshot = state.snapshot(BUNDLE)) {
            assertThat(changed(snapshot)).containsExactly("pages/P2.md");
            assertThat(titles(snapshot)).containsExactly("P1", "P2 again");
            state.treeWritten(snapshot);
            state.written(snapshot, AT);
        }
        assertThat(state.unwritten()).isEmpty();
        try (OkfSnapshot snapshot = state.snapshot(BUNDLE)) {
            assertThat(snapshot.behind()).isFalse();
            assertThat(snapshot.treeBehind()).isFalse();
        }
    }

    @Test
    void aTreeAtAnotherPlaceHasNothingYet() throws Exception {
        keep(P1, "pages/P1.md", "P1");
        keep(P2, "pages/P2.md", "P2");
        try (OkfSnapshot snapshot = state.snapshot(BUNDLE)) {
            state.treeWritten(snapshot);
            state.written(snapshot, AT);
        }
        OkfBinding slower = new OkfBinding(BINDING.settings().toBuilder().setQuiet(
                Duration.newBuilder().setSeconds(99)).build(), BINDING.secrets());
        state.keep(BUNDLE, slower, P2, entry("pages/P2.md", "P2"), false, null);
        try (OkfSnapshot snapshot = state.snapshot(BUNDLE)) {
            assertThat(changed(snapshot)).containsExactly("pages/P2.md");
        }

        OkfBinding moved = new OkfBinding(OkfSinkSettings.newBuilder().setFilesystem(
                FilesystemSinkSettings.newBuilder().setDirectory("/elsewhere")).build(), BINDING.secrets());
        state.keep(BUNDLE, moved, P2, entry("pages/P2.md", "P2"), false, null);

        try (OkfSnapshot snapshot = state.snapshot(BUNDLE)) {
            assertThat(changed(snapshot)).containsExactlyInAnyOrder("pages/P1.md", "pages/P2.md");
        }
    }

    private static OkfBinding archives(OkfArchives archives, int directory) {
        return new OkfBinding(OkfSinkSettings.newBuilder().setFilesystem(FilesystemSinkSettings.newBuilder()
                .setDirectory("/out-" + directory)).setArchives(archives)
                .setArchiveInterval(Duration.newBuilder().setSeconds(60)).build(), BINDING.secrets());
    }

    /** What is found of the bundle after a change delivered with a binding, by a process started again. */
    private OkfSnapshot changedWith(OkfBinding binding) throws Exception {
        state.keep(BUNDLE, binding, P1, entry("pages/P1.md", "P1"), false, null);
        state.close();
        state = OkfStates.open(file());
        return state.snapshot(BUNDLE);
    }

    @Test
    void archivesWaitForTheIntervalSinceTheirLastWrite() throws Exception {
        OkfBinding both = archives(OkfArchives.OKF_ARCHIVES_UNSPECIFIED, 1);
        try (OkfSnapshot snapshot = changedWith(both)) {
            assertThat(snapshot.archivesWait(AT)).as("never written").isNull();
            state.treeWritten(snapshot);
            state.written(snapshot, AT);
        }

        try (OkfSnapshot snapshot = changedWith(both)) {
            assertThat(snapshot.archivesWait(AT)).isEqualTo(AT.plusSeconds(60));
            assertThat(snapshot.archivesWait(AT.plusSeconds(60).minusNanos(1))).isEqualTo(AT.plusSeconds(60));
            assertThat(snapshot.archivesWait(AT.plusSeconds(60))).isNull();
            assertThat(snapshot.archivesWait(AT.minusSeconds(1))).as("a clock that was set back").isNull();
            state.treeWritten(snapshot);
        }
        assertThat(state.unwritten()).as("the archives wait").containsOnlyKeys(BUNDLE);

        try (OkfSnapshot snapshot = changedWith(both)) {
            assertThat(snapshot.archivesWait(AT)).as("the tree written meanwhile").isEqualTo(AT.plusSeconds(60));
            state.archivesLeft(snapshot, null);
        }
        try (OkfSnapshot snapshot = changedWith(both)) {
            assertThat(snapshot.archivesWait(AT)).as("a write that did not end").isNull();
        }
        try (OkfSnapshot snapshot = changedWith(BINDING)) {
            assertThat(snapshot.archivesWait(AT)).as("no interval").isNull();
        }
    }

    @Test
    void aBundleKnowsWhichArchivesToDropAtItsPlace() throws Exception {
        try (OkfSnapshot snapshot = changedWith(archives(OkfArchives.OKF_ARCHIVES_WARC, 1))) {
            assertThat(snapshot.droppedArchives()).as("a place nothing is known of").containsExactly(Archive.ZIP);
            state.treeWritten(snapshot);
            state.written(snapshot, AT);
        }
        try (OkfSnapshot snapshot = changedWith(archives(OkfArchives.OKF_ARCHIVES_NONE, 1))) {
            assertThat(snapshot.droppedArchives()).containsExactly(Archive.WARC);
            assertThat(snapshot.archivesWait(AT)).as("none is left to wait").isNull();
            state.written(snapshot, AT);
        }
        assertThat(state.unwritten()).isEmpty();
        try (OkfSnapshot snapshot = changedWith(archives(OkfArchives.OKF_ARCHIVES_ZIP, 1))) {
            assertThat(snapshot.droppedArchives()).isEmpty();
            assertThat(snapshot.archivesWait(AT)).as("the zip was not written yet").isNull();
            state.written(snapshot, AT);
        }

        try (OkfSnapshot snapshot = changedWith(archives(OkfArchives.OKF_ARCHIVES_NONE, 2))) {
            assertThat(snapshot.droppedArchives()).as("another place").containsExactly(Archive.ZIP, Archive.WARC);
            state.treeWritten(snapshot);
        }
        try (OkfSnapshot snapshot = changedWith(archives(OkfArchives.OKF_ARCHIVES_NONE, 2))) {
            assertThat(snapshot.droppedArchives()).as("not dropped yet").containsExactly(Archive.ZIP, Archive.WARC);
        }
    }

    @Test
    void aPathAnotherEntityHasIsRefusedAndNothingIsKept() throws Exception {
        keep(P1, "pages/same.md", "P1");
        keep(P2, "pages/P2.md", "P2");

        assertThatThrownBy(() -> keep(P2, "pages/same.md", "P2 renamed"))
                .isInstanceOfSatisfying(SinkFailure.class, failure -> assertThat(failure.status().getCode())
                        .isEqualTo(Status.Code.INVALID_ARGUMENT))
                .hasMessageContaining("fake:conn-1:page:P1").hasMessageContaining("fake:conn-1:page:P2")
                .hasMessageContaining("pages/same.md");

        try (OkfSnapshot snapshot = state.snapshot(BUNDLE)) {
            assertThat(titles(snapshot)).containsExactly("P2", "P1");
            assertThat(removed(snapshot)).isEmpty();
        }
        assertThat(keep(P1, "pages/same.md", "P1 again")).as("its own path").isTrue();
        assertThat(state.keep(new OkfBundleId("b1", "fake", "conn-2"), BINDING, P2, entry("pages/same.md", "P2"),
                false, null)).as("a path of another bundle").isTrue();
    }

    @Test
    void anEntityThatMovesFreesItsPath() throws Exception {
        keep(P1, "old/doc.md", "P1");
        try (OkfSnapshot snapshot = state.snapshot(BUNDLE)) {
            state.treeWritten(snapshot);
        }
        keep(P1, "new/doc.md", "P1");
        try (OkfSnapshot snapshot = state.snapshot(BUNDLE)) {
            assertThat(removed(snapshot)).containsExactly("old/doc.md", "old/index.md");
        }

        keep(P2, "old/doc.md", "P2");

        try (OkfSnapshot snapshot = state.snapshot(BUNDLE)) {
            assertThat(titles(snapshot)).containsExactly("P1", "P2");
            assertThat(removed(snapshot)).as("the path has a file again").isEmpty();
            state.treeWritten(snapshot);
        }
        keep(P2, "new/other.md", "P2");
        try (OkfSnapshot snapshot = state.snapshot(BUNDLE)) {
            assertThat(removed(snapshot)).containsExactly("old/doc.md", "old/index.md");
            state.treeWritten(snapshot);
        }
        try (OkfSnapshot snapshot = state.snapshot(BUNDLE)) {
            assertThat(removed(snapshot)).isEmpty();
        }
    }

    @Test
    void aDeletedEntityGivesItsPathUp() throws Exception {
        keep(P1, "pages/same.md", "P1");
        assertThat(state.delete(BUNDLE, BINDING, P1)).isTrue();
        try (OkfSnapshot snapshot = state.snapshot(BUNDLE)) {
            snapshot.entries(entry -> assertThat(entry.concept().status())
                    .hasValue(ai.pipestream.okf.OkfConcept.Status.DEPRECATED));
            assertThat(titles(snapshot)).containsExactly("P1");
        }

        keep(P2, "pages/same.md", "P2");

        try (OkfSnapshot snapshot = state.snapshot(BUNDLE)) {
            assertThat(titles(snapshot)).containsExactly("P2");
            assertThat(removed(snapshot)).isEmpty();
        }
        assertThat(state.delete(BUNDLE, BINDING, P1)).as("nothing is kept of it any more").isFalse();
        assertThat(state.keep(BUNDLE, BINDING, P1, OkfState.deprecated(entry("pages/same.md", "P1")), true, null))
                .as("a deleted entity whose path is taken").isFalse();
        try (OkfSnapshot snapshot = state.snapshot(BUNDLE)) {
            assertThat(titles(snapshot)).containsExactly("P2");
        }
    }

    @Test
    void contentIsKeptInChunksAndReadBackInThem() throws Exception {
        byte[] bytes = new byte[3 * OkfStateContent.CHUNK_BYTES + 17];
        new Random(42).nextBytes(bytes);
        try (OkfStateContent content = state.content()) {
            for (int i = 0; i < bytes.length; i += 100_000) {
                content.write(bytes, i, Math.min(100_000, bytes.length - i));
            }
            assertThat(content.measured().getSizeBytes()).isEqualTo(bytes.length);
            state.keep(BUNDLE, BINDING, P1, entry("pages/P1.md", "P1"), false, content);
            content.kept();
        }

        assertThat(count("SELECT COUNT(*) FROM okf_chunks")).isEqualTo(4);
        assertThat(count("SELECT MAX(LENGTH(bytes)) FROM okf_chunks")).isEqualTo(OkfStateContent.CHUNK_BYTES);
        List<CatalogEntry> found = new ArrayList<>();
        ByteArrayOutputStream read = new ByteArrayOutputStream();
        try (OkfSnapshot snapshot = state.snapshot(BUNDLE)) {
            snapshot.entries(entry -> {
                found.add(entry);
                entry.resourceBody().writeTo(read);
            });
        }
        assertThat(read.toByteArray()).isEqualTo(bytes);
        assertThat(found).singleElement().satisfies(entry -> {
            assertThat(entry.captured()).isTrue();
            assertThat(entry.resourceBody().sha1())
                    .isEqualTo(MeasuredContent.of(bytes).sha1());
        });
    }

    @Test
    void contentNoEntryHasIsDropped() throws Exception {
        byte[] bytes = new byte[2 * OkfStateContent.CHUNK_BYTES + 1];
        try (OkfStateContent refused = state.content()) {
            refused.write(bytes);
            assertThat(count("SELECT COUNT(*) FROM okf_chunks")).isEqualTo(2);
        }
        assertThat(count("SELECT COUNT(*) FROM okf_chunks")).isZero();

        for (int i = 0; i < 2; i++) {
            try (OkfStateContent kept = state.content()) {
                kept.write(bytes);
                kept.measured();
                state.keep(BUNDLE, BINDING, P1, entry("pages/P1.md", "P1"), false, kept);
                kept.kept();
            }
        }
        assertThat(count("SELECT COUNT(*) FROM okf_chunks")).as("the latest content alone").isEqualTo(3);

        OkfStateContent unfinished = state.content();
        unfinished.write(bytes);
        assertThat(count("SELECT COUNT(*) FROM okf_chunks")).isEqualTo(5);
        state.close();
        state = OkfStates.open(file());
        assertThat(count("SELECT COUNT(*) FROM okf_chunks")).as("the unfinished content is gone").isEqualTo(3);
    }

    @Test
    void secretsAreSealedAndNeedTheirKey() throws Exception {
        keep(P1, "pages/P1.md", "P1");
        state.close();

        try (Stream<Path> files = Files.list(root)) {
            assertThat(files.toList()).isNotEmpty().allSatisfy(file -> assertThat(
                    new String(Files.readAllBytes(file), StandardCharsets.ISO_8859_1)).doesNotContain("open-sesame"));
        }
        byte[] other = new byte[32];
        other[0] = 1;
        assertThatThrownBy(() -> OkfState.open(url(), AesGcmSeal.fromBase64(Base64.getEncoder()
                .encodeToString(other)))).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("another key");
    }

    @Test
    void aDatabaseThatIsNoFileIsRefused() {
        for (String url : List.of("jdbc:sqlite::memory:", "jdbc:sqlite:", "jdbc:sqlite:file::memory:?cache=shared")) {
            assertThatThrownBy(() -> OkfState.open(url, seal())).as(url)
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("not a file");
        }
    }

    @Test
    void aDatabaseThatFailsIsAnIoFailure() {
        state.close();

        assertThatThrownBy(() -> keep(P1, "pages/P1.md", "P1")).isInstanceOf(IOException.class)
                .hasMessageContaining("could not keep an entry");
    }
}
