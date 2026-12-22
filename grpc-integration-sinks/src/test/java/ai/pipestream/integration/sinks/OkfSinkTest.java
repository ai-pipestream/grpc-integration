package ai.pipestream.integration.sinks;

import static ai.pipestream.integration.sinks.SinkTestSupport.change;
import static ai.pipestream.integration.sinks.SinkTestSupport.ref;
import static ai.pipestream.integration.sinks.SinkTestSupport.request;
import static ai.pipestream.integration.sinks.SinkTestSupport.seal;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import ai.pipestream.integration.sinks.v1.FilesystemSinkSettings;
import ai.pipestream.integration.sinks.v1.OkfSinkSettings;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.DeliverResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.okf.MeasuredContent;
import ai.pipestream.okf.warc.WarcParse;
import ai.pipestream.output.OutputContent;
import com.google.protobuf.Any;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The OKF sink over SinkService, with rules for the fake connector. */
class OkfSinkTest {

    private static final ChangeOperation UPSERT = ChangeOperation.CHANGE_OPERATION_UPSERT;
    private static final int INVALID = Status.Code.INVALID_ARGUMENT.value();
    private static final int OK = Status.Code.OK.value();

    /** A clock tests move by hand. */
    private static final class MovingClock extends Clock {
        private volatile Instant now = Instant.parse("2026-12-16T12:00:00Z");

        void advance(Duration by) {
            now = now.plus(by);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }

    @TempDir
    Path root;

    private final MovingClock clock = new MovingClock();
    private final List<String> reads = new CopyOnWriteArrayList<>();
    private int writes;
    private OkfState state;
    private OkfSink okf;
    private SinkTestSupport sink;
    private OkfSinkSettings settings;

    @BeforeEach
    void start() throws Exception {
        start(root.resolve("state"));
        settings = settings("out");
    }

    private void start(Path directory) throws Exception {
        start(directory, write -> {
            writes++;
            write.run();
        });
    }

    private void start(Path directory, Executor writers) throws Exception {
        EntityContent content = (entity, out) -> {
            String id = entity.getRef().getNativeId();
            reads.add(id);
            if (id.equals("broken")) {
                throw new SinkFailure(Status.UNAVAILABLE.withDescription("core down"));
            }
            if (id.equals("large")) {
                large().writeTo(out);
            } else if (!id.equals("bare")) {
                out.write(("bytes of " + id).getBytes(StandardCharsets.UTF_8));
            }
            return !id.equals("bare");
        };
        Files.createDirectories(directory);
        state = OkfState.open("jdbc:sqlite:" + directory.resolve("okf.db"), seal());
        okf = new OkfSink(state, List.of(OkfTestRules.fake()), content, clock, writers);
        sink = new SinkTestSupport(okf);
    }

    /** Five chunks of the state and a few bytes, made as they are written. */
    private static OutputContent large() {
        byte[] piece = "0123456789".repeat(1000).getBytes(StandardCharsets.UTF_8);
        return out -> {
            for (int i = 0; i < 530; i++) {
                out.write(piece);
            }
        };
    }

    @AfterEach
    void stop() {
        sink.close();
    }

    /**
     * Starts a sink on what is on disk now, as after a crash: the files are copied while the first sink has
     * them open, and the first is then stopped.
     */
    private void crash() throws Exception {
        Path copy = Files.createDirectories(root.resolve("state-" + Files.list(root).count()));
        Path running;
        try (Stream<Path> states = Files.list(root)) {
            running = states.filter(path -> path.getFileName().toString().startsWith("state")
                    && Files.exists(path.resolve("okf.db"))).max(Comparator.naturalOrder()).orElseThrow();
        }
        for (String file : List.of("okf.db", "okf.db-wal")) {
            Files.copy(running.resolve(file), copy.resolve(file));
        }
        sink.close();
        start(copy);
    }

    private OkfSinkSettings settings(String directory) {
        return OkfSinkSettings.newBuilder().setFilesystem(FilesystemSinkSettings.newBuilder()
                .setDirectory(root.resolve(directory).toString()).setPrefix("bundles")).setQuiet(seconds(30))
                .setMaxDelay(seconds(300)).setFirstRetry(seconds(10)).setMaxRetry(seconds(40)).build();
    }

    private static com.google.protobuf.Duration seconds(long seconds) {
        return com.google.protobuf.Duration.newBuilder().setSeconds(seconds).build();
    }

    private Path bundle() {
        return root.resolve("out/bundles/fake/conn-1");
    }

    private String file(String path) throws IOException {
        return Files.readString(bundle().resolve(path), StandardCharsets.UTF_8);
    }

    private String concept(String id) throws IOException {
        return file("okf/pages/" + id + ".md");
    }

    private void writeQuiet() {
        clock.advance(Duration.ofSeconds(30));
        okf.writeDue();
    }

    private DeliverResponse deliver(EntityRef ref, long rowVersion) throws Exception {
        return sink.deliver(request("d" + rowVersion, settings, change(UPSERT, ref, rowVersion))).get(0);
    }

    private DeliverResponse delete(EntityRef ref, long rowVersion) throws Exception {
        return sink.deliver(request("d" + rowVersion, settings, Change.newBuilder().setChangeId("c" + rowVersion)
                .setOperation(ChangeOperation.CHANGE_OPERATION_DELETE).setRowVersion(rowVersion)
                .setEntity(Entity.newBuilder().setRef(ref)).build())).get(0);
    }

    /** Delivers a doc whose title gives it the path {@code docs-<directory>/doc.md}. */
    private DeliverResponse doc(String id, int directory) throws Exception {
        return sink.deliver(request("d", settings, Change.newBuilder().setChangeId("c").setOperation(UPSERT)
                .setEntity(Entity.newBuilder().setRef(ref("doc", id)).setTitle(String.valueOf(directory))
                        .setPayload(Any.pack(Timestamp.getDefaultInstance()))).build())).get(0);
    }

    private List<String> zipped() throws IOException {
        try (ZipFile zip = new ZipFile(bundle().resolve("bundle.zip").toFile())) {
            return zip.stream().map(ZipEntry::getName).toList();
        }
    }

    private List<String> tree() throws IOException {
        Path tree = bundle().resolve("okf");
        try (Stream<Path> files = Files.walk(tree)) {
            return files.filter(Files::isRegularFile).map(file -> tree.relativize(file).toString()).toList();
        }
    }

    private List<WarcParse.Record> warc() throws IOException {
        try (GZIPInputStream in = new GZIPInputStream(Files.newInputStream(bundle().resolve("bundle.warc.gz")))) {
            return WarcParse.parse(in.readAllBytes());
        }
    }

    @Test
    void aConnectionsBundleIsWrittenOnceItsDeliveriesAreQuiet() throws Exception {
        List<DeliverResponse> answers = sink.deliver(
                request("d1", settings, change(UPSERT, ref("page", "P1"), 1)),
                request("d2", settings, change(UPSERT, ref("page", "P2"), 2)),
                request("d3", settings, change(UPSERT, ref("unmapped", "S1"), 3)));

        assertThat(answers).extracting(answer -> answer.getAck().getReceipt()).containsOnly("bundles/fake/conn-1");
        clock.advance(Duration.ofSeconds(29));
        okf.writeDue();
        assertThat(bundle()).doesNotExist();

        clock.advance(Duration.ofSeconds(1));
        okf.writeDue();

        assertThat(bundle().resolve("bundle.warc.gz")).isNotEmptyFile();
        assertThat(concept("P1")).contains("Page P1").contains("Seen at 1970-01-01T00:00:01Z");
        assertThat(concept("P2")).contains("Page P2");
        assertThat(file("okf/index.md")).contains("Fake crawl", "pages/P1.md", "pages/P2.md");
        assertThat(zipped()).containsExactlyInAnyOrderElementsOf(tree());
    }

    @Test
    void aDeletedEntityStaysInTheBundleAsDeprecated() throws Exception {
        deliver(ref("page", "P1"), 1);
        delete(ref("page", "P1"), 2);
        assertThat(delete(ref("page", "unknown"), 3).hasAck()).isTrue();
        writeQuiet();

        assertThat(concept("P1")).contains("status: deprecated").contains("Page P1");
        assertThat(tree()).doesNotContain("pages/unknown.md");
    }

    @Test
    void deliveriesThatKeepComingAreWrittenAfterTheLongestDelay() throws Exception {
        for (int i = 1; i <= 11; i++) {
            if (i > 1) {
                clock.advance(Duration.ofSeconds(29));
            }
            deliver(ref("page", "P" + i), i);
            okf.writeDue();
            assertThat(bundle()).doesNotExist();
        }

        clock.advance(Duration.ofSeconds(10));
        okf.writeDue();

        assertThat(bundle().resolve("bundle.zip")).isNotEmptyFile();
    }

    @Test
    void onlyWhatChangedOfTheTreeIsWrittenAgain() throws Exception {
        deliver(ref("page", "P1"), 1);
        deliver(ref("page", "P2"), 2);
        writeQuiet();
        Files.writeString(bundle().resolve("okf/pages/P1.md"), "as the first write left it");

        deliver(ref("page", "P2"), 7);
        deliver(ref("page", "P3"), 8);
        writeQuiet();

        assertThat(concept("P1")).isEqualTo("as the first write left it");
        assertThat(concept("P2")).contains("Seen at 1970-01-01T00:00:07Z");
        assertThat(file("okf/pages/index.md")).contains("P1.md", "P2.md", "P3.md");
        assertThat(zipped()).contains("pages/P1.md", "pages/P2.md", "pages/P3.md");
        assertThat(warc()).filteredOn(record -> record.type().equals("conversion"))
                .extracting(WarcParse.Record::targetUri).containsExactly("urn:okf:0.2:pages/P1.md",
                        "urn:okf:0.2:pages/P2.md", "urn:okf:0.2:pages/P3.md");
    }

    @Test
    void aBundleWhoseStoreChangesIsWrittenWholeAtTheNewPlace() throws Exception {
        deliver(ref("page", "P1"), 1);
        writeQuiet();
        settings = settings("moved");

        deliver(ref("page", "P2"), 2);
        writeQuiet();

        Path moved = root.resolve("moved/bundles/fake/conn-1/okf/pages");
        assertThat(moved.resolve("P1.md")).isNotEmptyFile();
        assertThat(moved.resolve("P2.md")).isNotEmptyFile();
        assertThat(tree()).doesNotContain("pages/P2.md");
    }

    @Test
    void kindsWhoseRulesReadContentAreMappedWithWhatWasRead() throws Exception {
        List<DeliverResponse> answers = sink.deliver(
                request("d1", settings, change(UPSERT, ref("file", "F1"), 1)),
                request("d2", settings, change(UPSERT, ref("page", "P1"), 2)),
                request("d3", settings, change(UPSERT, ref("file", "broken"), 3)),
                request("d4", settings, change(UPSERT, ref("file", "bare"), 4)),
                request("d5", settings, change(UPSERT, ref("file", "large"), 5)),
                request("d6", settings, change(UPSERT, ref("space", "ENG"), 6)));

        assertThat(answers).extracting(DeliverResponse::getDeliveryId, answer -> answer.getError().getCode(),
                answer -> answer.getError().getMessage())
                .containsExactlyInAnyOrder(tuple("d1", OK, ""), tuple("d2", OK, ""),
                        tuple("d3", Status.Code.UNAVAILABLE.value(), "core down"), tuple("d4", OK, ""),
                        tuple("d5", OK, ""), tuple("d6", OK, ""));
        assertThat(reads).containsExactlyInAnyOrder("F1", "broken", "bare", "large");
        writeQuiet();
        List<WarcParse.Record> resources = warc().stream().filter(record -> record.type().equals("resource"))
                .toList();
        assertThat(resources).extracting(WarcParse.Record::targetUri).containsExactly(
                "https://example.invalid/F1", "https://example.invalid/large", "https://example.invalid/ENG",
                "urn:okf:0.2:collection");
        assertThat(new String(resources.get(0).block(), StandardCharsets.UTF_8)).isEqualTo("bytes of F1");
        assertThat(resources.get(1).contentLength()).isEqualTo(5_300_000);
        assertThat(resources.get(1).blockDigest()).isEqualTo(MeasuredContent.measure(large()).sha1())
                .isEqualTo(MeasuredContent.of(resources.get(1).block()).sha1());
        assertThat(new String(resources.get(2).block(), StandardCharsets.UTF_8)).isEqualTo("space ENG");
        assertThat(file("okf/files/F1.md")).contains(HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256").digest("bytes of F1".getBytes(
                        StandardCharsets.UTF_8))));
        assertThat(file("okf/files/bare.md")).contains("capture: not_fetched");
    }

    @Test
    void aConnectorWithoutRulesOrABindingWithoutAStoreFailsForGood() throws Exception {
        EntityRef other = EntityRef.newBuilder().setConnectorId("other").setConnectionId("c").setKind("page")
                .setNativeId("X").build();

        List<DeliverResponse> answers = sink.deliver(
                request("d1", settings, change(UPSERT, other, 1)),
                request("d2", OkfSinkSettings.getDefaultInstance(), change(UPSERT, ref("page", "P1"), 1)));

        assertThat(answers).extracting(DeliverResponse::getDeliveryId, answer -> answer.getError().getCode())
                .containsExactlyInAnyOrder(tuple("d1", Status.Code.FAILED_PRECONDITION.value()),
                        tuple("d2", INVALID));
    }

    @Test
    void timesTheSinkCannotUseAreInvalid() throws Exception {
        for (OkfSinkSettings bad : List.of(settings.toBuilder().setQuiet(seconds(-1)).build(),
                settings.toBuilder().setMaxDelay(seconds(Long.MAX_VALUE)).build(),
                settings.toBuilder().setFirstRetry(seconds(0)).build(),
                settings.toBuilder().setMaxRetry(seconds(0)).clearFirstRetry().build(),
                settings.toBuilder().setFirstRetry(seconds(41)).build())) {
            assertThat(sink.deliver(request("d1", bad, change(UPSERT, ref("page", "P1"), 1)))).as("%s", bad)
                    .singleElement().satisfies(answer -> assertThat(answer.getError().getCode()).isEqualTo(INVALID));
        }
        OkfBinding binding = OkfBinding.of(Any.pack(settings("out").toBuilder().clearQuiet().clearMaxDelay()
                .clearFirstRetry().clearMaxRetry().build()), Any.getDefaultInstance());
        assertThat(binding.timing()).isEqualTo(new BundleSchedule.Timing(Duration.ofSeconds(30),
                Duration.ofMinutes(10), Duration.ofSeconds(10), Duration.ofMinutes(15)));
    }

    @Test
    void anEntryTheBundleCannotHoldIsRefusedAtDelivery() throws Exception {
        List<DeliverResponse> answers = sink.deliver(
                request("untyped", settings, change(UPSERT, ref("untyped", "U1"), 1)),
                request("reserved", settings, change(UPSERT, ref("space", "index"), 2)),
                request("dots", settings, change(UPSERT, ref("raw", "../elsewhere.md"), 3)),
                request("absolute", settings, change(UPSERT, ref("raw", "/etc/x.md"), 4)),
                request("own", settings, change(UPSERT, ref("raw", "references/skills/run-okf-sink.md"), 5)),
                request("long", settings, change(UPSERT, ref("page", "x".repeat(300)), 6)),
                request("fine", settings, change(UPSERT, ref("page", "P1"), 7)));

        assertThat(answers).extracting(DeliverResponse::getDeliveryId, answer -> answer.getError().getCode())
                .containsExactlyInAnyOrder(tuple("untyped", INVALID), tuple("reserved", INVALID),
                        tuple("dots", INVALID), tuple("absolute", INVALID), tuple("own", INVALID),
                        tuple("long", INVALID), tuple("fine", OK));
        assertThat(answers).filteredOn(answer -> answer.getDeliveryId().equals("reserved")).singleElement()
                .satisfies(answer -> assertThat(answer.getError().getMessage()).contains("space index",
                        "spaces/index.md", "reserves"));
        writeQuiet();
        assertThat(concept("P1")).contains("Page P1");
        assertThat(tree()).noneMatch(path -> path.startsWith("spaces/"));
    }

    @Test
    void anEntityWhosePathAnotherHasIsRefusedAndTheOtherStays() throws Exception {
        assertThat(deliver(ref("page", "a b"), 1).hasAck()).isTrue();

        DeliverResponse refused = deliver(ref("page", "a_b"), 2);

        assertThat(refused.getError().getCode()).isEqualTo(INVALID);
        assertThat(refused.getError().getMessage()).contains("page:a b", "page:a_b", "pages/a_b.md");
        assertThat(deliver(ref("page", "a b"), 3).hasAck()).as("the same entity again").isTrue();
        writeQuiet();
        assertThat(concept("a_b")).contains("Page a b").contains("00:00:03Z");

        delete(ref("page", "a b"), 4);
        assertThat(deliver(ref("page", "a_b"), 5).hasAck()).as("once the other is deleted").isTrue();
        writeQuiet();
        assertThat(concept("a_b")).contains("Page a_b").doesNotContain("deprecated");
        assertThat(deliver(ref("page", "a b"), 6).getError().getCode()).isEqualTo(INVALID);
    }

    @Test
    void anEntityThatMovesLeavesNoFileAndNoIndexBehind() throws Exception {
        doc("D1", 1);
        writeQuiet();
        assertThat(tree()).contains("docs-1/doc.md", "docs-1/index.md");

        assertThat(doc("D1", 2).hasAck()).isTrue();
        writeQuiet();

        assertThat(tree()).contains("docs-2/doc.md", "docs-2/index.md").doesNotContain("docs-1/doc.md",
                "docs-1/index.md");
        assertThat(file("okf/index.md")).contains("docs-2/doc.md").doesNotContain("docs-1");
        assertThat(doc("D2", 1).hasAck()).as("the path it left").isTrue();
        assertThat(doc("D2", 2).getError().getCode()).as("the path it has").isEqualTo(INVALID);
        writeQuiet();
        assertThat(file("okf/docs-1/doc.md")).contains("Doc D2");
    }

    @Test
    void anAckedDeliveryIsWrittenAfterACrashWithoutAnother() throws Exception {
        assertThat(deliver(ref("page", "P1"), 1).hasAck()).isTrue();
        assertThat(deliver(ref("file", "large"), 2).hasAck()).isTrue();

        crash();
        okf.writeDue();

        assertThat(concept("P1")).contains("Page P1");
        assertThat(warc()).anySatisfy(record -> assertThat(record.contentLength()).isEqualTo(5_300_000));
        writes = 0;
        crash();
        writeQuiet();
        assertThat(writes).as("everything was written before this crash").isZero();
    }

    @Test
    void aDeliveryKeptButNotAckedIsTakenAgainAfterACrash() throws Exception {
        deliver(ref("page", "P1"), 1);
        crash();

        assertThat(deliver(ref("page", "P1"), 1).hasAck()).as("the core sends it again").isTrue();
        writeQuiet();

        assertThat(tree()).filteredOn(path -> path.startsWith("pages/")).containsExactlyInAnyOrder("pages/P1.md",
                "pages/index.md");
    }

    @Test
    void aTreeHalfWrittenIsFinishedAfterACrash() throws Exception {
        deliver(ref("page", "P1"), 1);
        deliver(ref("page", "P2"), 2);
        Path obstacle = Files.createDirectories(bundle().resolve("okf/pages/P2.md/x"));
        writeQuiet();
        assertThat(concept("P1")).contains("Page P1");
        assertThat(bundle().resolve("okf/index.md")).as("no index before its files").doesNotExist();
        Files.delete(obstacle);
        Files.delete(obstacle.getParent());

        crash();
        okf.writeDue();

        assertThat(concept("P2")).contains("Page P2");
        assertThat(file("okf/index.md")).contains("pages/P1.md", "pages/P2.md");
        assertThat(zipped()).containsExactlyInAnyOrderElementsOf(tree());
    }

    @Test
    void archivesNotWrittenAreWrittenAfterACrashAndTheTreeIsLeft() throws Exception {
        deliver(ref("page", "P1"), 1);
        Path obstacle = Files.createDirectories(bundle().resolve("bundle.zip/x"));
        writeQuiet();
        assertThat(concept("P1")).contains("Page P1");
        Files.writeString(bundle().resolve("okf/pages/P1.md"), "as the first write left it");
        Files.delete(obstacle);
        Files.delete(obstacle.getParent());

        crash();
        okf.writeDue();

        assertThat(zipped()).contains("pages/P1.md");
        assertThat(warc()).isNotEmpty();
        assertThat(concept("P1")).isEqualTo("as the first write left it");
    }

    @Test
    void aDeliveryThatCannotBeKeptIsTriedAgainByTheCore() throws Exception {
        state.close();

        assertThat(deliver(ref("page", "P1"), 1).getError().getCode()).isEqualTo(Status.Code.UNAVAILABLE.value());
        assertThat(deliver(ref("file", "F1"), 2).getError().getCode()).isEqualTo(Status.Code.UNAVAILABLE.value());
        assertThat(delete(ref("page", "P1"), 3).getError().getCode()).isEqualTo(Status.Code.UNAVAILABLE.value());
    }

    @Test
    void aFailingBundleWaitsLongerEachTimeAndTouchesNothingMeanwhile() throws Exception {
        deliver(ref("page", "P1"), 1);
        Path obstacle = Files.createDirectories(bundle().resolve("okf/pages/P1.md/x"));
        writeQuiet();
        assertThat(writes).isEqualTo(1);
        int tries = 1;
        for (int wait : new int[] {10, 20, 40, 40}) {
            for (int second = 1; second < wait; second++) {
                clock.advance(Duration.ofSeconds(1));
                okf.writeDue();
            }
            assertThat(writes).as("tries before the wait of %s seconds ends", wait).isEqualTo(tries);
            clock.advance(Duration.ofSeconds(1));
            okf.writeDue();
            tries++;
            assertThat(writes).isEqualTo(tries);
        }
        Files.delete(obstacle);
        Files.delete(obstacle.getParent());
        clock.advance(Duration.ofSeconds(40));
        okf.writeDue();
        assertThat(concept("P1")).contains("Page P1");
        assertThat(bundle().resolve("bundle.zip")).isNotEmptyFile();

        tries = writes;
        clock.advance(Duration.ofHours(1));
        okf.writeDue();
        assertThat(writes).as("nothing is left to write").isEqualTo(tries);
    }

    @Test
    void aConnectionThatHangsOrFailsDelaysNoOther() throws Exception {
        List<Runnable> handed = new ArrayList<>();
        sink.close();
        start(root.resolve("state-hanging"), handed::add);
        deliver(ref("page", "P1"), 1);
        clock.advance(Duration.ofSeconds(30));
        okf.writeDue();
        assertThat(handed).as("the write that hangs").hasSize(1);
        EntityRef other = ref("page", "P1").toBuilder().setConnectionId("conn-2").build();
        deliver(other, 2);
        clock.advance(Duration.ofSeconds(30));
        okf.writeDue();

        assertThat(handed).as("the first is not handed out twice").hasSize(2);
        handed.get(1).run();

        assertThat(root.resolve("out/bundles/fake/conn-2/bundle.zip")).isNotEmptyFile();
        assertThat(bundle()).doesNotExist();
        handed.get(0).run();
        assertThat(bundle().resolve("bundle.zip")).isNotEmptyFile();
    }

    @Test
    void connectionsWhoseIdsAreNotSafePathsGetPlacesOfTheirOwn() throws Exception {
        String one = deliver(ref("page", "P1").toBuilder().setConnectionId("a b").build(), 1).getAck().getReceipt();
        String two = deliver(ref("page", "P1").toBuilder().setConnectionId("a_b").build(), 2).getAck().getReceipt();

        assertThat(one).startsWith("bundles/fake/").isNotEqualTo(two);
        assertThat(two).isEqualTo("bundles/fake/a_b");
    }
}
