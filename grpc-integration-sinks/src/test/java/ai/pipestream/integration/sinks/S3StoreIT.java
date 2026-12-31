package ai.pipestream.integration.sinks;

import static ai.pipestream.integration.sinks.SinkTestSupport.change;
import static ai.pipestream.integration.sinks.SinkTestSupport.ref;
import static ai.pipestream.integration.sinks.SinkTestSupport.request;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.integration.sinks.v1.OkfSinkSecrets;
import ai.pipestream.integration.sinks.v1.OkfSinkSettings;
import ai.pipestream.integration.sinks.v1.S3SinkSettings;
import ai.pipestream.integration.sinks.v1.SinkRecord;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliverResponse;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.okf.warc.WarcParse;
import ai.pipestream.output.OutputObject;
import ai.pipestream.output.s3.S3OutputStore;
import com.google.protobuf.Any;
import com.google.protobuf.BytesValue;
import com.google.protobuf.ByteString;
import com.google.protobuf.Duration;
import io.grpc.Status;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.zip.GZIPInputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Object;

/** The S3 sink, and the OKF sink's bundles in S3, against the S3 store of {@code compose/stores.yml}. */
@EnabledIfSystemProperty(named = Stores.ENABLED, matches = "true")
class S3StoreIT {

    private static final ChangeOperation UPSERT = ChangeOperation.CHANGE_OPERATION_UPSERT;
    private static final int PART = S3OutputStore.MIN_PART_BYTES;

    private final S3Client s3 = Stores.s3();
    private final String bucket = Stores.unique("stores");
    private final S3SinkSettings settings = Stores.s3Settings(bucket);
    private SinkTestSupport sink;

    @BeforeEach
    void start() throws IOException {
        s3.createBucket(request -> request.bucket(bucket));
        sink = new SinkTestSupport(new OutputSink(new S3Targets()));
    }

    @AfterEach
    void stop() {
        sink.close();
        s3.close();
    }

    private static DeliverRequest delivery(String id, S3SinkSettings settings, Change change) {
        return request(id, settings, change).toBuilder().setSecrets(Stores.packedS3Secrets()).build();
    }

    private ResponseBytes<GetObjectResponse> object(String key) {
        return s3.getObjectAsBytes(request -> request.bucket(bucket).key(key));
    }

    private List<String> keys() {
        return s3.listObjectsV2Paginator(request -> request.bucket(bucket)).contents().stream().map(S3Object::key)
                .toList();
    }

    private int openUploads() {
        return s3.listMultipartUploads(request -> request.bucket(bucket)).uploads().size();
    }

    private static byte[] random(int size) {
        byte[] bytes = new byte[size];
        new Random(size).nextBytes(bytes);
        return bytes;
    }

    @Test
    void theLatestRecordOfAnEntityIsTheObjectAtItsKey() throws Exception {
        DeliverRequest first = delivery("d1", settings, change(UPSERT, ref("page", "P1"), 1));
        DeliverRequest delete = delivery("d2", settings,
                change(ChangeOperation.CHANGE_OPERATION_DELETE, ref("page", "P1"), 2));

        assertThat(sink.deliver(first).getFirst().getAck().getReceipt())
                .isEqualTo("exports/fake/conn-1/page/P1.pb");
        ResponseBytes<GetObjectResponse> stored = object("exports/fake/conn-1/page/P1.pb");
        assertThat(SinkRecord.parseFrom(stored.asByteArray()).getChange()).isEqualTo(first.getChange());
        assertThat(stored.response().contentType()).isEqualTo("application/x-protobuf");
        assertThat(stored.response().contentEncoding()).isNull();

        assertThat(sink.deliver(delete).getFirst().hasAck()).isTrue();
        assertThat(SinkRecord.parseFrom(object("exports/fake/conn-1/page/P1.pb").asByteArray()).getChange())
                .isEqualTo(delete.getChange());
        assertThat(keys()).containsExactly("exports/fake/conn-1/page/P1.pb");
    }

    @Test
    void anyIdMakesAKeyTheStoreGivesBack() throws Exception {
        List<String> ids = List.of("a b", "a+b", "a/b", "a%2Fb", "é/日本", "../up", "x?y=z&w#f", "b!-_.*'()",
                "0".repeat(2000), "https://site.example/sites/A B/Doc.docx");
        List<DeliverRequest> deliveries = new ArrayList<>();
        for (String id : ids) {
            deliveries.add(delivery(id, settings, change(UPSERT, ref("page", id), 1)));
        }

        List<DeliverResponse> answers = sink.deliver(deliveries.toArray(DeliverRequest[]::new));

        assertThat(answers).hasSameSizeAs(ids).allSatisfy(answer -> {
            assertThat(answer.hasAck()).as(answer.toString()).isTrue();
            EntityRef stored = SinkRecord.parseFrom(object(answer.getAck().getReceipt()).asByteArray()).getChange()
                    .getEntity().getRef();
            assertThat(stored.getNativeId()).isEqualTo(answer.getDeliveryId());
        });
        assertThat(keys()).hasSameSizeAs(ids);
    }

    @Test
    void recordsLargerThanAPartArriveWholeWhenSentAtOnce() throws Exception {
        S3SinkSettings parts = settings.toBuilder().setPartSizeBytes(PART).build();
        List<DeliverRequest> deliveries = new ArrayList<>();
        for (int size : new int[] {PART - 200, PART, PART + 1, 2 * PART, 2 * PART + 12_345}) {
            Change change = change(UPSERT, ref("page", "S" + size), 1);
            deliveries.add(delivery("S" + size, parts, change.toBuilder().setEntity(change.getEntity().toBuilder()
                    .setPayload(Any.pack(BytesValue.of(ByteString.copyFrom(random(size)))))).build()));
        }

        List<DeliverResponse> answers = sink.deliver(deliveries.toArray(DeliverRequest[]::new));

        assertThat(answers).hasSameSizeAs(deliveries).allMatch(DeliverResponse::hasAck);
        for (DeliverRequest delivery : deliveries) {
            assertThat(SinkRecord.parseFrom(object("exports/fake/conn-1/page/" + delivery.getDeliveryId() + ".pb")
                    .asByteArray()).getChange().equals(delivery.getChange())).as(delivery.getDeliveryId()).isTrue();
        }
        assertThat(openUploads()).isZero();
    }

    @Test
    void partsThatAreExactlyFullAndAnUploadThatBreaksLeaveNoUploadOpen() throws Exception {
        byte[] twoParts = random(2 * PART);
        try (OutputTarget target = new S3Targets().open(Any.pack(settings.toBuilder().setPartSizeBytes(PART)
                .build()), Stores.packedS3Secrets())) {
            target.store().put(OutputObject.of("full.bin", twoParts, "application/octet-stream"));
            assertThat(object("full.bin").asByteArray()).isEqualTo(twoParts);
            assertThat(object("full.bin").response().contentType()).isEqualTo("application/octet-stream");
            target.store().put(OutputObject.of("empty.bin", new byte[0], "application/octet-stream"));
            assertThat(object("empty.bin").asByteArray()).isEmpty();

            assertThatThrownBy(() -> target.store().put(new OutputObject("broken.bin", out -> {
                out.write(twoParts);
                out.write(1);
                assertThat(openUploads()).isEqualTo(1);
                throw new IOException("the source broke");
            }, "application/octet-stream"))).isInstanceOf(IOException.class).hasMessage("the source broke");
            assertThat(openUploads()).isZero();

            target.store().delete("full.bin");
            target.store().delete("never.bin");
        }
        assertThat(keys()).containsExactly("empty.bin");
    }

    private Status.Code refused(DeliverRequest delivery) throws Exception {
        DeliverResponse answer = sink.deliver(delivery).getFirst();
        assertThat(answer.hasError()).as(answer.toString()).isTrue();
        assertThat(answer.getError().getMessage()).doesNotContain("stores-test-secret");
        return Status.fromCodeValue(answer.getError().getCode()).getCode();
    }

    @Test
    void aStoreThatCannotBeWrittenToIsTriedAgain() throws Exception {
        Change change = change(UPSERT, ref("page", "P1"), 1);

        assertThat(refused(delivery("bucket", settings.toBuilder().setBucket(bucket + "-missing").build(), change)))
                .isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(refused(delivery("secret", settings, change).toBuilder().setSecrets(Any.pack(Stores.s3Secrets()
                .toBuilder().setSecretAccessKey("wrong").build())).build())).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(refused(delivery("key id", settings, change).toBuilder().setSecrets(Any.pack(Stores.s3Secrets()
                .toBuilder().setAccessKeyId("nobody").build())).build())).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(refused(delivery("port", settings.toBuilder().setEndpoint("http://localhost:1").build(), change)))
                .isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(refused(delivery("host", settings.toBuilder().setEndpoint("http://s3.invalid:9000").build(),
                change))).isEqualTo(Status.Code.UNAVAILABLE);

        assertThat(sink.deliver(delivery("right", settings, change)).getFirst().hasAck()).isTrue();
    }

    @Test
    void theOkfSinkKeepsABundleInABucket(@TempDir Path directory) throws Exception {
        OkfSinkSettings okf = OkfSinkSettings.newBuilder().setS3(settings).setQuiet(Duration.newBuilder()
                .setNanos(1)).build();
        Any secrets = Any.pack(OkfSinkSecrets.newBuilder().setS3(Stores.s3Secrets()).build());
        OkfState state = OkfStates.open(directory.resolve("okf.db"));
        OkfSink bundles = new OkfSink(state, List.of(OkfTestRules.fake()), EntityContent.NONE, Clock.systemUTC(),
                Runnable::run);
        try (SinkTestSupport served = new SinkTestSupport(bundles)) {
            assertThat(served.deliver(
                    request("d1", okf, change(UPSERT, ref("page", "P1"), 1)).toBuilder().setSecrets(secrets).build(),
                    request("d2", okf, change(UPSERT, ref("page", "P 2"), 2)).toBuilder().setSecrets(secrets).build()))
                    .allMatch(DeliverResponse::hasAck);
            bundles.writeDue();
            assertThat(object("exports/fake/conn-1/okf/pages/P1.md").asUtf8String()).contains("Page P1");
            assertThat(served.deliver(request("d3", okf, change(ChangeOperation.CHANGE_OPERATION_DELETE,
                    ref("page", "P1"), 3)).toBuilder().setSecrets(secrets).build())).allMatch(DeliverResponse::hasAck);
            bundles.writeDue();
        }

        String root = "exports/fake/conn-1/";
        assertThat(object(root + "okf/pages/P1.md").asUtf8String()).contains("status: deprecated");
        List<String> tree = keys().stream().filter(key -> key.startsWith(root + "okf/"))
                .map(key -> key.substring((root + "okf/").length())).toList();
        List<String> zipped = new ArrayList<>();
        try (ZipInputStream zip = new ZipInputStream(new ByteArrayInputStream(object(root + "bundle.zip")
                .asByteArray()))) {
            for (ZipEntry entry = zip.getNextEntry(); entry != null; entry = zip.getNextEntry()) {
                zipped.add(entry.getName());
                assertThat(new String(zip.readAllBytes(), StandardCharsets.UTF_8)).as(entry.getName())
                        .isEqualTo(object(root + "okf/" + entry.getName()).asUtf8String());
            }
        }
        assertThat(zipped).contains("pages/P1.md", "index.md").containsExactlyInAnyOrderElementsOf(tree);
        try (GZIPInputStream warc = new GZIPInputStream(new ByteArrayInputStream(object(root + "bundle.warc.gz")
                .asByteArray()))) {
            assertThat(WarcParse.parse(warc.readAllBytes())).extracting(WarcParse.Record::type)
                    .contains("conversion");
        }
    }
}
