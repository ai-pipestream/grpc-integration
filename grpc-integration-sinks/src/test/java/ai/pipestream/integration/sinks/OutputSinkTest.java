package ai.pipestream.integration.sinks;

import static ai.pipestream.integration.sinks.SinkTestSupport.change;
import static ai.pipestream.integration.sinks.SinkTestSupport.ref;
import static ai.pipestream.integration.sinks.SinkTestSupport.request;
import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.sinks.v1.FilesystemSinkSettings;
import ai.pipestream.integration.sinks.v1.KafkaSinkSettings;
import ai.pipestream.integration.sinks.v1.SinkRecord;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliverResponse;
import ai.pipestream.integration.v1.DescribeSinkRequest;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.SinkDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import io.grpc.Status;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The filesystem sink over SinkService. */
class OutputSinkTest {

    @TempDir
    Path root;

    private SinkTestSupport sink;
    private FilesystemSinkSettings settings;

    @BeforeEach
    void start() throws Exception {
        sink = new SinkTestSupport(new OutputSink(new FilesystemTargets()));
        settings = FilesystemSinkSettings.newBuilder().setDirectory(root.resolve("out").toString())
                .setPrefix("export").build();
    }

    @AfterEach
    void stop() {
        sink.close();
    }

    @Test
    void theSinkDescribesItsSettingsTypeWithEveryImport() throws Exception {
        SinkDescriptor descriptor = sink.blocking.describeSink(DescribeSinkRequest.getDefaultInstance()).getSink();

        assertThat(descriptor.getSinkId()).isEqualTo("filesystem");
        assertThat(descriptor.getSettingsType()).isEqualTo("ai.pipestream.integration.sinks.v1.FilesystemSinkSettings");
        assertThat(descriptor.getSecretsType()).isEmpty();
        FileDescriptor[] built = new FileDescriptor[descriptor.getTypes().getFileCount()];
        for (int i = 0; i < built.length; i++) {
            built[i] = FileDescriptor.buildFrom(descriptor.getTypes().getFile(i), Arrays.copyOf(built, i));
        }
        assertThat(built[built.length - 1].findMessageTypeByName("FilesystemSinkSettings")).isNotNull();
    }

    @Test
    void theLatestRecordOfEachEntityIsKeptAndADeleteReplacesIt() throws Exception {
        EntityRef page = ref("page", "P1");
        Entity control = Entity.newBuilder().setRef(ref("group", "G1")).setRevisionId("g1").build();
        DeliverRequest first = request("d1", settings, change(ChangeOperation.CHANGE_OPERATION_UPSERT, page, 3))
                .toBuilder().addAccessControls(control).build();

        List<DeliverResponse> answers = sink.deliver(first);

        assertThat(answers).singleElement().satisfies(answer -> {
            assertThat(answer.getDeliveryId()).isEqualTo("d1");
            assertThat(answer.getAck().getReceipt()).isEqualTo("export/fake/conn-1/page/P1.pb");
        });
        Path file = root.resolve("out/export/fake/conn-1/page/P1.pb");
        SinkRecord stored = SinkRecord.parseFrom(Files.readAllBytes(file));
        assertThat(stored.getChange()).isEqualTo(first.getChange());
        assertThat(stored.getAccessControlsList()).containsExactly(control);
        assertThat(stored.getBindingId()).isEqualTo("b1");
        assertThat(stored.getRunId()).isEqualTo("run-1");

        sink.deliver(request("d2", settings, change(ChangeOperation.CHANGE_OPERATION_DELETE, page, 4)));

        assertThat(SinkRecord.parseFrom(Files.readAllBytes(file)).getChange().getOperation())
                .isEqualTo(ChangeOperation.CHANGE_OPERATION_DELETE);
    }

    @Test
    void idsThatAreNotSafePathsGetKeysOfTheirOwn() throws Exception {
        List<DeliverResponse> answers = sink.deliver(
                request("d1", settings, change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "a/b"), 1)),
                request("d2", settings, change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "a_b"), 2)),
                request("d3", settings, change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", ".."), 3)));

        assertThat(answers).extracting(answer -> answer.getAck().getReceipt()).doesNotHaveDuplicates()
                .contains("export/fake/conn-1/page/a_b.pb")
                .allSatisfy(receipt -> assertThat(receipt).doesNotContain("..").startsWith("export/fake/conn-1/page/"));
        for (DeliverResponse answer : answers) {
            assertThat(root.resolve("out").resolve(answer.getAck().getReceipt())).exists();
        }
    }

    @Test
    void settingsTheSinkCannotUseFailTheDeliveryForGood() throws Exception {
        List<DeliverResponse> answers = sink.deliver(
                request("d1", FilesystemSinkSettings.getDefaultInstance(),
                        change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 1)),
                request("d2", KafkaSinkSettings.newBuilder().setTopic("t").build(),
                        change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 1)),
                request("d3", settings.toBuilder().setPrefix("../elsewhere").build(),
                        change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 1)));

        assertThat(answers).extracting(answer -> answer.getError().getCode())
                .containsOnly(Status.Code.INVALID_ARGUMENT.value());
    }

    @Test
    void aStoreThatFailsIsUnavailableAndTheAnswerNamesTheFailureWithoutItsPackage() throws Exception {
        Path file = Files.createFile(root.resolve("a-file"));

        List<DeliverResponse> answers = sink.deliver(request("d1", settings.toBuilder().setDirectory(file.toString())
                .build(), change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 1)));

        assertThat(answers).singleElement().satisfies(answer -> {
            assertThat(answer.getError().getCode()).isEqualTo(Status.Code.UNAVAILABLE.value());
            assertThat(answer.getError().getMessage()).isEqualTo("FileAlreadyExistsException: " + file);
        });
        assertThat(new FilesystemTargets().status(new AccessDeniedException("/out")).getDescription())
                .isEqualTo("AccessDeniedException: /out");
    }

    @Test
    void aBindingWhoseSettingsChangeWritesWhereTheyNowSay() throws Exception {
        sink.deliver(request("d1", settings, change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 1)));
        FilesystemSinkSettings moved = settings.toBuilder().setDirectory(root.resolve("moved").toString()).build();

        sink.deliver(request("d2", moved, change(ChangeOperation.CHANGE_OPERATION_UPSERT, ref("page", "P1"), 2)));

        assertThat(root.resolve("moved/export/fake/conn-1/page/P1.pb")).exists();
    }
}
