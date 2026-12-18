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
import com.google.protobuf.ByteString;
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
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The OKF sink over SinkService, with rules for the fake connector. */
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

    @TempDir
    Path root;

    private final MovingClock clock = new MovingClock();
    private final MemoryOkfEntryStore entries = new MemoryOkfEntryStore();
    private final List<String> reads = new CopyOnWriteArrayList<>();
    private OkfSink okf;
    private SinkTestSupport sink;
    private OkfSinkSettings settings;

    @BeforeEach
    void start() throws Exception {
        EntityContent content = entity -> {
            String id = entity.getRef().getNativeId();
            reads.add(id);
            if (id.equals("broken")) {
                throw new SinkFailure(Status.UNAVAILABLE.withDescription("core down"));
            }
            return ByteString.copyFromUtf8("bytes of " + id);
        };
        okf = new OkfSink(entries, List.of(OkfTestRules.fake()), content, clock);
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
        assertThat(concept("P1")).contains("Page P1").contains("Seen at 1970-01-01T00:00:01Z");
        assertThat(concept("P2")).contains("Page P2");
        assertThat(Files.readString(bundle().resolve("okf/index.md"), StandardCharsets.UTF_8)).contains("Fake crawl");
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
    void kindsWhoseRulesReadContentAreMappedWithTheirBytes() throws Exception {
        List<DeliverResponse> answers = sink.deliver(
                request("d1", settings, change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("file", "F1"), 1)),
                request("d2", settings, change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 2)),
                request("d3", settings, change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("file", "broken"), 3)));

        assertThat(answers).extracting(DeliverResponse::getDeliveryId, answer -> answer.getError().getCode(),
                answer -> answer.getError().getMessage())
                .containsExactlyInAnyOrder(
                        tuple("d1", Status.Code.OK.value(), ""),
                        tuple("d2", Status.Code.OK.value(), ""),
                        tuple("d3", Status.Code.UNAVAILABLE.value(), "core down"));
        assertThat(reads).containsExactlyInAnyOrder("F1", "broken");
        assertThat(entries.get("b1", ref("file", "F1")).orElseThrow().getResourceBody().toStringUtf8())
                .isEqualTo("bytes of F1");
        assertThat(entries.get("b1", ref("page", "P1")).orElseThrow().hasResourceBody()).isFalse();
    }

    @Test
    void aConnectorWithoutRulesOrABindingWithoutAStoreFailsForGood() throws Exception {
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

    @Test
    void anEntryTheWriterWouldRefuseIsRefusedAtDelivery() throws Exception {
        List<DeliverResponse> answers = sink.deliver(
                request("d1", settings, change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("untyped", "U1"), 1)),
                request("d2", settings, change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 2)));

        assertThat(answers).extracting(DeliverResponse::getDeliveryId, answer -> answer.getError().getCode())
                .containsExactlyInAnyOrder(
                        tuple("d1", Status.Code.INVALID_ARGUMENT.value()),
                        tuple("d2", Status.Code.OK.value()));
        assertThat(answers).filteredOn(answer -> answer.getDeliveryId().equals("d1")).singleElement()
                .satisfies(answer -> assertThat(answer.getError().getMessage()).contains("untyped U1"));
        clock.advance(Duration.ofSeconds(30));
        okf.writeDue();
        assertThat(concept("P1")).contains("Page P1");
    }
}
