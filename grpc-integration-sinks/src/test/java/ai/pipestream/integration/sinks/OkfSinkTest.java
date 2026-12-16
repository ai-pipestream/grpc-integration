package ai.pipestream.integration.sinks;

import static ai.pipestream.integration.sinks.SinkTestSupport.change;
import static ai.pipestream.integration.sinks.SinkTestSupport.ref;
import static ai.pipestream.integration.sinks.SinkTestSupport.request;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import ai.pipestream.integration.sinks.v1.FilesystemSinkSettings;
import ai.pipestream.integration.sinks.v1.OkfSinkSettings;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.DeliverResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.okf.CatalogEntry;
import ai.pipestream.okf.OkfActor;
import ai.pipestream.okf.OkfConcept;
import ai.pipestream.okf.OkfEntityMapper;
import io.grpc.Status;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The OKF sink over SinkService, with a mapper for the fake connector. */
class OkfSinkTest {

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

    /** Maps a page of the fake connector to one concept; other kinds stay out. */
    private static final class PageMapper implements OkfEntityMapper {
        @Override
        public String connectorId() {
            return "fake";
        }

        @Override
        public Optional<CatalogEntry> entry(Entity entity) {
            if (!entity.getRef().getKind().equals("page")) {
                return Optional.empty();
            }
            String id = entity.getRef().getNativeId();
            return Optional.of(CatalogEntry.notFetched("pages/" + id + ".md",
                    OkfConcept.of("page").title("Page " + id).build(), "https://example.invalid/" + id,
                    "text/html", "page"));
        }

        @Override
        public String title() {
            return "Fake crawl";
        }

        @Override
        public String description() {
            return "Pages of the fake connector.";
        }

        @Override
        public String actor() {
            return OkfActor.process("okf-sink-test");
        }

        @Override
        public String software() {
            return "okf-sink-test";
        }
    }

    @TempDir
    Path root;

    private final MovingClock clock = new MovingClock();
    private OkfSink okf;
    private SinkTestSupport sink;
    private OkfSinkSettings settings;

    @BeforeEach
    void start() throws Exception {
        okf = new OkfSink(new MemoryOkfChanges(), List.of(new PageMapper()), clock);
        sink = new SinkTestSupport(okf);
        settings = OkfSinkSettings.newBuilder().setFilesystem(FilesystemSinkSettings.newBuilder()
                .setDirectory(root.toString()).setPrefix("bundles")).setQuiet(seconds(30)).setMaxDelay(seconds(300))
                .build();
    }

    @AfterEach
    void stop() {
        sink.close();
    }

    private static com.google.protobuf.Duration seconds(long seconds) {
        return com.google.protobuf.Duration.newBuilder().setSeconds(seconds).build();
    }

    private Path bundle() {
        return root.resolve("bundles/fake/conn-1");
    }

    private String concept(String id) throws Exception {
        try (Stream<Path> files = Files.walk(bundle().resolve("okf"))) {
            Path file = files.filter(path -> path.getFileName().toString().equals(id + ".md")).findFirst()
                    .orElseThrow();
            return Files.readString(file, StandardCharsets.UTF_8);
        }
    }

    @Test
    void aConnectionsBundleIsWrittenOnceItsDeliveriesAreQuiet() throws Exception {
        List<DeliverResponse> answers = sink.deliver(
                request("d1", settings, change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 1)),
                request("d2", settings, change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P2"), 2)),
                request("d3", settings, change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("space", "S1"), 3)));

        assertThat(answers).extracting(answer -> answer.getAck().getReceipt()).containsOnly("bundles/fake/conn-1");
        clock.advance(Duration.ofSeconds(29));
        okf.writeDue();
        assertThat(bundle()).doesNotExist();

        clock.advance(Duration.ofSeconds(1));
        okf.writeDue();

        assertThat(bundle().resolve("bundle.zip")).isNotEmptyFile();
        assertThat(bundle().resolve("bundle.warc.gz")).isNotEmptyFile();
        assertThat(concept("P1")).contains("Page P1");
        assertThat(concept("P2")).contains("Page P2");
    }

    @Test
    void aDeletedEntityStaysInTheBundleAsDeprecated() throws Exception {
        sink.deliver(request("d1", settings, change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 1)));
        Change delete = Change.newBuilder().setChangeId("c2").setOperation(ChangeOperation.CHANGE_OPERATION_DELETE)
                .setRowVersion(2).setEntity(Entity.newBuilder().setRef(ref("page", "P1"))).build();

        sink.deliver(request("d2", settings, delete));
        clock.advance(Duration.ofSeconds(30));
        okf.writeDue();

        assertThat(concept("P1")).contains("status: deprecated");
    }

    @Test
    void deliveriesThatKeepComingAreWrittenAfterTheLongestDelay() throws Exception {
        for (int i = 1; i <= 11; i++) {
            if (i > 1) {
                clock.advance(Duration.ofSeconds(29));
            }
            sink.deliver(request("d" + i, settings,
                    change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P" + i), i)));
            okf.writeDue();
            assertThat(bundle()).doesNotExist();
        }

        clock.advance(Duration.ofSeconds(10));
        okf.writeDue();

        assertThat(bundle().resolve("bundle.zip")).isNotEmptyFile();
    }

    @Test
    void aConnectorWithoutAMapperOrABindingWithoutAStoreFailsForGood() throws Exception {
        EntityRef other = EntityRef.newBuilder().setConnectorId("other").setConnectionId("c").setKind("page")
                .setNativeId("X").build();

        List<DeliverResponse> answers = sink.deliver(
                request("d1", settings, change(ChangeOperation.CHANGE_OPERATION_UPSERT, other, 1)),
                request("d2", OkfSinkSettings.getDefaultInstance(),
                        change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 1)));

        assertThat(answers).extracting(DeliverResponse::getDeliveryId, answer -> answer.getError().getCode())
                .containsExactlyInAnyOrder(
                        tuple("d1", Status.Code.FAILED_PRECONDITION.value()),
                        tuple("d2", Status.Code.INVALID_ARGUMENT.value()));
    }
}
