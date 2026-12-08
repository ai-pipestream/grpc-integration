package ai.pipestream.integration.catalog;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.HookPhase;
import ai.pipestream.integration.v1.HookRegistration;
import ai.pipestream.integration.v1.SinkDescriptor;
import com.google.protobuf.Any;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.rpc.ErrorInfo;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;

import java.time.Instant;
import java.time.InstantSource;
import java.util.List;
import java.util.Map;

/** Descriptor sets, descriptors and typed messages the catalog tests share. */
final class CatalogFixtures {

    static final String SETTINGS = "fixtures.confluence.Settings";
    static final String SECRETS = "fixtures.confluence.Secrets";
    static final String PAGE = "fixtures.confluence.Page";
    static final String TEXT = "fixtures.parse.Text";
    static final String SINK_SETTINGS = "fixtures.s3.Settings";
    static final String SINK_SECRETS = "fixtures.s3.Secrets";

    private CatalogFixtures() {
    }

    /** A clock that moves only when a test moves it. */
    static final class TestClock implements InstantSource {

        private Instant now = Instant.parse("2026-01-01T00:00:00Z");

        @Override
        public Instant instant() {
            return now;
        }

        void tick() {
            now = now.plusSeconds(1);
        }
    }

    static FieldDescriptorProto.Builder field(String name, int number, FieldDescriptorProto.Type type) {
        return FieldDescriptorProto.newBuilder().setName(name).setNumber(number).setType(type)
                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL);
    }

    static FieldDescriptorProto.Builder text(String name, int number) {
        return field(name, number, FieldDescriptorProto.Type.TYPE_STRING);
    }

    static DescriptorProto.Builder message(String name, FieldDescriptorProto.Builder... fields) {
        DescriptorProto.Builder message = DescriptorProto.newBuilder().setName(name);
        for (FieldDescriptorProto.Builder field : fields) {
            message.addField(field);
        }
        return message;
    }

    static FileDescriptorProto.Builder file(String name, String protoPackage, DescriptorProto.Builder... messages) {
        FileDescriptorProto.Builder file = FileDescriptorProto.newBuilder()
                .setName(name).setPackage(protoPackage).setSyntax("proto3");
        for (DescriptorProto.Builder message : messages) {
            file.addMessageType(message);
        }
        return file;
    }

    static FileDescriptorSet set(FileDescriptorProto.Builder... files) {
        FileDescriptorSet.Builder set = FileDescriptorSet.newBuilder();
        for (FileDescriptorProto.Builder file : files) {
            set.addFile(file);
        }
        return set.build();
    }

    /** The Confluence fixture's file: Limits, Settings, Secrets and Page. */
    static FileDescriptorProto.Builder confluenceFile() {
        return file("fixtures/confluence.proto", "fixtures.confluence",
                message("Limits",
                        field("max_pages", 1, FieldDescriptorProto.Type.TYPE_INT32),
                        field("max_bytes", 2, FieldDescriptorProto.Type.TYPE_INT64)),
                message("Settings",
                        text("base_url", 1),
                        field("limits", 2, FieldDescriptorProto.Type.TYPE_MESSAGE)
                                .setTypeName(".fixtures.confluence.Limits"),
                        text("spaces", 3).setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)),
                message("Secrets", text("token", 1), text("client_secret", 2)),
                message("Page", text("title", 1), text("body", 2)));
    }

    static FileDescriptorSet confluenceTypes() {
        return set(confluenceFile());
    }

    static FileDescriptorSet parseTypes() {
        return set(file("fixtures/parse.proto", "fixtures.parse", message("Text", text("text", 1))));
    }

    static FileDescriptorSet sinkTypes() {
        return set(file("fixtures/s3.proto", "fixtures.s3",
                message("Settings", text("bucket", 1), text("prefix", 2)),
                message("Secrets", text("access_key", 1), text("secret_key", 2))));
    }

    static EntityKind kind(String kind, String payloadType) {
        return EntityKind.newBuilder().setKind(kind).setPayloadType(payloadType).build();
    }

    /** The "confluence" connector: settings, secrets and one kind, page. */
    static ConnectorDescriptor.Builder confluence() {
        return ConnectorDescriptor.newBuilder()
                .setConnectorId("confluence")
                .setDisplayName("Confluence")
                .setVersion("1")
                .setSettingsType(SETTINGS)
                .setSecretsType(SECRETS)
                .addKinds(kind("page", PAGE))
                .setTypes(confluenceTypes());
    }

    /** The "s3" sink with settings and secrets. */
    static SinkDescriptor.Builder s3() {
        return SinkDescriptor.newBuilder()
                .setSinkId("s3")
                .setDisplayName("S3")
                .setSettingsType(SINK_SETTINGS)
                .setSecretsType(SINK_SECRETS)
                .setTypes(sinkTypes());
    }

    /** A POST hook on EXTRACT at an endpoint of its own. */
    static HookRegistration.Builder hook(String id) {
        return HookRegistration.newBuilder()
                .setHookId(id)
                .setAction(Action.ACTION_EXTRACT)
                .setPhase(HookPhase.HOOK_PHASE_POST)
                .setEndpoint("hooks");
    }

    /**
     * Packs a message of a fixture type.
     *
     * @param types the set that holds the type
     * @param type the full name
     * @param fields values by field name; a nested message is a map
     */
    static Any pack(FileDescriptorSet types, String type, Map<String, Object> fields) {
        return Typed.pack(build(Schemas.types(types).message(type), fields));
    }

    static Any settings(String baseUrl) {
        return pack(confluenceTypes(), SETTINGS, Map.of("base_url", baseUrl));
    }

    static Any secrets(Map<String, Object> fields) {
        return pack(confluenceTypes(), SECRETS, fields);
    }

    static Any sinkSettings(String bucket) {
        return pack(sinkTypes(), SINK_SETTINGS, Map.of("bucket", bucket));
    }

    static Any sinkSecrets(Map<String, Object> fields) {
        return pack(sinkTypes(), SINK_SECRETS, fields);
    }

    /** Reads one field of a packed fixture message. */
    static Object read(FileDescriptorSet types, Any any, String field) {
        Descriptor type = Schemas.types(types).message(Typed.name(any));
        DynamicMessage message = Typed.stored(any, type).build();
        return message.getField(type.findFieldByName(field));
    }

    /** A call a test expects a status from. */
    interface Call {
        void run() throws Exception;
    }

    static Status.Code code(Call call) {
        try {
            call.run();
        } catch (StatusRuntimeException e) {
            return e.getStatus().getCode();
        } catch (Exception e) {
            throw new AssertionError("the call failed without a status", e);
        }
        return Status.Code.OK;
    }

    static StatusRuntimeException failure(Call call) {
        try {
            call.run();
        } catch (StatusRuntimeException e) {
            return e;
        } catch (Exception e) {
            throw new AssertionError("the call failed without a status", e);
        }
        throw new AssertionError("the call did not fail");
    }

    /** The reason of the ErrorInfo a failure carries, or empty. */
    static String reason(StatusRuntimeException failure) throws Exception {
        com.google.rpc.Status status = StatusProto.fromThrowable(failure);
        if (status == null) {
            return "";
        }
        for (Any detail : status.getDetailsList()) {
            if (detail.is(ErrorInfo.class)) {
                return detail.unpack(ErrorInfo.class).getReason();
            }
        }
        return "";
    }

    private static DynamicMessage build(Descriptor type, Map<?, ?> fields) {
        DynamicMessage.Builder message = DynamicMessage.newBuilder(type);
        fields.forEach((name, value) -> {
            FieldDescriptor field = type.findFieldByName(String.valueOf(name));
            if (value instanceof Map<?, ?> nested) {
                message.setField(field, build(field.getMessageType(), nested));
            } else if (value instanceof List<?> list) {
                list.forEach(item -> message.addRepeatedField(field, item));
            } else {
                message.setField(field, value);
            }
        });
        return message.build();
    }
}
