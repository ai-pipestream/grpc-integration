package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ActionSupport;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.DescribeResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.ExtractResponse;
import ai.pipestream.integration.v1.FetchFrame;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.FetchResponse;
import ai.pipestream.integration.v1.KindCapabilities;
import ai.pipestream.integration.v1.Mapping;
import ai.pipestream.integration.v1.MappingRule;
import ai.pipestream.integration.v1.Projection;
import ai.protomolt.proto.projection.FieldProjection;
import ai.protomolt.proto.projection.ProjectionPaths;
import ai.protomolt.proto.projection.ProjectionProto;
import ai.protomolt.proto.projection.ProjectionSources;
import com.google.protobuf.Any;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DescriptorProtos.MessageOptions;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Duration;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Struct;
import com.google.protobuf.Timestamp;
import com.google.protobuf.Value;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Types, definitions and a connector for the Map and Project tests. The
 * connector's {@code fixtures.wiki.Page} has a title, a body, repeated
 * sections and labels, an edit time and a word count. The transforms bring
 * their own {@code fixtures.search} types: {@code Chunk}, which a mapping
 * fills, and {@code Summary}, which carries protomolt projection options.
 * None of the types is compiled into the build.
 */
final class TransformFixtures {

    /** The connector's page payload type. */
    static final String PAGE = "fixtures.wiki.Page";
    /** The output type of the mappings. */
    static final String CHUNK = "fixtures.search.Chunk";
    /** The output type of the projections. */
    static final String SUMMARY = "fixtures.search.Summary";
    /** When every entity was read. */
    static final Timestamp READ_AT = Timestamp.newBuilder().setSeconds(1_800_000_000L).build();

    private static final FileDescriptorProto WIKI_FILE = FileDescriptorProto.newBuilder()
            .setName("fixtures/wiki.proto").setPackage("fixtures.wiki").setSyntax("proto3")
            .addDependency("google/protobuf/timestamp.proto")
            .addMessageType(DescriptorProto.newBuilder().setName("Section")
                    .addField(string("anchor", 1)).addField(string("heading", 2)).addField(string("text", 3)))
            .addMessageType(DescriptorProto.newBuilder().setName("Page")
                    .addField(string("title", 1)).addField(string("body", 2))
                    .addField(message("sections", 3, ".fixtures.wiki.Section")
                            .setLabel(FieldDescriptorProto.Label.LABEL_REPEATED))
                    .addField(string("labels", 4).setLabel(FieldDescriptorProto.Label.LABEL_REPEATED))
                    .addField(message("edited", 5, ".google.protobuf.Timestamp"))
                    .addField(int64("words", 6)))
            .build();

    private static final FileDescriptorProto SEARCH_FILE = FileDescriptorProto.newBuilder()
            .setName("fixtures/search.proto").setPackage("fixtures.search").setSyntax("proto3")
            .addDependency("google/protobuf/timestamp.proto")
            .addDependency("ai/protomolt/proto/projection/v1/projection.proto")
            .addMessageType(DescriptorProto.newBuilder().setName("Origin")
                    .addField(string("page_id", 1)).addField(string("revision", 2)))
            .addMessageType(DescriptorProto.newBuilder().setName("Chunk")
                    .addField(string("page_title", 1)).addField(string("heading", 2)).addField(string("text", 3))
                    .addField(int64("length", 4)).addField(message("origin", 5, ".fixtures.search.Origin"))
                    .addField(string("labels", 6).setLabel(FieldDescriptorProto.Label.LABEL_REPEATED))
                    .addField(message("edited", 7, ".google.protobuf.Timestamp")))
            .addMessageType(DescriptorProto.newBuilder().setName("Summary")
                    .setOptions(MessageOptions.newBuilder().setExtension(ProjectionProto.sources,
                            ProjectionSources.newBuilder().addSource(PAGE).build()))
                    .addField(string("title", 1).setOptions(from(paths("title"))))
                    .addField(string("text", 2).setOptions(from(cel("source.body.upperAscii()"))))
                    .addField(int64("sections", 3).setOptions(from(cel("size(source.sections)"))))
                    .addField(string("origin", 4).setOptions(FieldOptions.newBuilder()
                            .setExtension(ProjectionProto.from, paths("missing"))
                            .setExtension(ProjectionProto.defaultFrom, FieldProjection.newBuilder()
                                    .setLiteral(Value.newBuilder().setStringValue("wiki")).build())))
                    .addField(int64("ratio", 5).setOptions(from(cel("100 / source.words")))))
            .addMessageType(DescriptorProto.newBuilder().setName("Bare").addField(string("title", 1)))
            .addMessageType(DescriptorProto.newBuilder().setName("Broken")
                    .setOptions(MessageOptions.newBuilder().setExtension(ProjectionProto.sources,
                            ProjectionSources.newBuilder().addSource(PAGE).build()))
                    .addField(string("title", 1).setOptions(from(cel("source.titel")))))
            .addMessageType(DescriptorProto.newBuilder().setName("Foreign")
                    .setOptions(MessageOptions.newBuilder().setExtension(ProjectionProto.sources,
                            ProjectionSources.newBuilder().addSource("fixtures.wiki.Section").build()))
                    .addField(string("title", 1).setOptions(from(paths("heading")))))
            .build();

    /** The connector's file. */
    static final FileDescriptor WIKI = file(WIKI_FILE, Timestamp.getDescriptor().getFile());
    /** The transforms' file. */
    static final FileDescriptor SEARCH = file(SEARCH_FILE, Timestamp.getDescriptor().getFile(),
            ProjectionProto.getDescriptor());
    /** The descriptor set the connector registers. */
    static final FileDescriptorSet WIKI_TYPES = FileDescriptorSet.newBuilder().addFile(WIKI_FILE)
            .addFile(Timestamp.getDescriptor().getFile().toProto())
            .addFile(Duration.getDescriptor().getFile().toProto()).build();
    /** The connector's descriptor set once the sections of its page are named {@code parts}. */
    static final FileDescriptorSet WIKI_TYPES_RENAMED = FileDescriptorSet.newBuilder()
            .addFile(WIKI_FILE.toBuilder().setMessageType(1, WIKI_FILE.getMessageType(1).toBuilder()
                    .setField(2, WIKI_FILE.getMessageType(1).getField(2).toBuilder().setName("parts"))))
            .addFile(Timestamp.getDescriptor().getFile().toProto())
            .addFile(Duration.getDescriptor().getFile().toProto()).build();
    /** The descriptor set a definition brings: its output types and the projection option imports. */
    static final FileDescriptorSet SEARCH_TYPES = FileDescriptorSet.newBuilder().addFile(SEARCH_FILE)
            .addFile(Timestamp.getDescriptor().getFile().toProto())
            .addFile(ProjectionProto.getDescriptor().toProto())
            .addFile(DescriptorProtos.getDescriptor().toProto())
            .addFile(Struct.getDescriptor().getFile().toProto()).build();

    private TransformFixtures() {
    }

    private static FieldDescriptorProto.Builder string(String name, int number) {
        return FieldDescriptorProto.newBuilder().setName(name).setNumber(number)
                .setType(FieldDescriptorProto.Type.TYPE_STRING).setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL);
    }

    private static FieldDescriptorProto.Builder int64(String name, int number) {
        return FieldDescriptorProto.newBuilder().setName(name).setNumber(number)
                .setType(FieldDescriptorProto.Type.TYPE_INT64).setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL);
    }

    private static FieldDescriptorProto.Builder message(String name, int number, String type) {
        return FieldDescriptorProto.newBuilder().setName(name).setNumber(number).setTypeName(type)
                .setType(FieldDescriptorProto.Type.TYPE_MESSAGE).setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL);
    }

    private static FieldProjection paths(String path) {
        return FieldProjection.newBuilder().setPaths(ProjectionPaths.newBuilder().addPath(path)).build();
    }

    private static FieldProjection cel(String expression) {
        return FieldProjection.newBuilder().setCel(expression).build();
    }

    private static FieldOptions from(FieldProjection projection) {
        return FieldOptions.newBuilder().setExtension(ProjectionProto.from, projection).build();
    }

    private static FileDescriptor file(FileDescriptorProto file, FileDescriptor... dependencies) {
        try {
            return FileDescriptor.buildFrom(file, dependencies);
        } catch (DescriptorValidationException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * A message type of the fixtures.
     *
     * @param name the full name
     * @return its descriptor
     */
    static Descriptor type(String name) {
        FileDescriptor file = name.startsWith("fixtures.wiki.") ? WIKI : SEARCH;
        return file.findMessageTypeByName(name.substring(name.lastIndexOf('.') + 1));
    }

    /**
     * A section of a page.
     *
     * @param anchor its anchor, unique in the page
     * @param heading its heading
     * @param text its text
     * @return the section
     */
    static DynamicMessage section(String anchor, String heading, String text) {
        Descriptor type = type("fixtures.wiki.Section");
        return DynamicMessage.newBuilder(type).setField(type.findFieldByName("anchor"), anchor)
                .setField(type.findFieldByName("heading"), heading).setField(type.findFieldByName("text"), text)
                .build();
    }

    /**
     * A page payload with labels "public" and "draft", edited at second 77.
     *
     * @param title its title
     * @param body its body
     * @param words its word count
     * @param sections its sections
     * @return the payload
     */
    static DynamicMessage wikiPage(String title, String body, long words, DynamicMessage... sections) {
        Descriptor type = type(PAGE);
        DynamicMessage.Builder page = DynamicMessage.newBuilder(type).setField(type.findFieldByName("title"), title)
                .setField(type.findFieldByName("body"), body).setField(type.findFieldByName("words"), words)
                .setField(type.findFieldByName("edited"), Timestamp.newBuilder().setSeconds(77).build())
                .addRepeatedField(type.findFieldByName("labels"), "public")
                .addRepeatedField(type.findFieldByName("labels"), "draft");
        for (DynamicMessage section : sections) {
            page.addRepeatedField(type.findFieldByName("sections"), section);
        }
        return page.build();
    }

    /**
     * The ref of an entity of the connection.
     *
     * @param kind its kind
     * @param nativeId its native id
     * @return the ref
     */
    static EntityRef ref(String kind, String nativeId) {
        return EntityRef.newBuilder().setConnectorId("fake").setConnectionId(CoreFixture.CONNECTION).setKind(kind)
                .setNativeId(nativeId).build();
    }

    /**
     * A page as the connector reads it.
     *
     * @param nativeId its native id
     * @param revisionId its revision
     * @param payload its payload
     * @return the envelope
     */
    static Entity page(String nativeId, String revisionId, DynamicMessage payload) {
        return Entity.newBuilder().setRef(ref("page", nativeId)).setRevisionId(revisionId)
                .setTitle("Page " + nativeId).setObservedAt(READ_AT)
                .setPayload(Any.newBuilder().setTypeUrl("type.googleapis.com/" + PAGE)
                        .setValue(payload.toByteString())).build();
    }

    /**
     * An upsert of an entity as the connector emits it.
     *
     * @param entity the entity
     * @return the change
     */
    static ExtractEvent upsert(Entity entity) {
        return ExtractEvent.newBuilder().setChange(Change.newBuilder()
                .setChangeId(entity.getRef().getNativeId() + "@" + entity.getRevisionId())
                .setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT).setEntity(entity)
                .setSource(ChangeSource.CHANGE_SOURCE_CRAWL).setOccurredAt(READ_AT)).build();
    }

    /**
     * Parses a payload of a fixture type.
     *
     * @param payload the packed payload
     * @return the message
     */
    static DynamicMessage unpack(Any payload) {
        try {
            return DynamicMessage.parseFrom(type(Fingerprints.typeName(payload.getTypeUrl())), payload.getValue());
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * Reads a field of a payload of a fixture type.
     *
     * @param payload the packed payload
     * @param field the field name
     * @return its value
     */
    static Object field(Any payload, String field) {
        DynamicMessage message = unpack(payload);
        return message.getField(message.getDescriptorForType().findFieldByName(field));
    }

    /**
     * A mapping of a page into one {@code chunk} per section, with id
     * {@code <page native id>#<anchor>}: the title by a text rule, the
     * section's heading, text and length by selectors, the page's
     * id and revision from the envelope into a nested message, the labels,
     * and the edit time only for a section whose heading is not "Draft".
     *
     * @return the definition
     */
    static Mapping.Builder chunks() {
        return Mapping.newBuilder().setSourceType(PAGE)
                .setOutputKind(EntityKind.newBuilder().setKind("chunk").setPayloadType(CHUNK))
                .setTypes(SEARCH_TYPES)
                .setFanOut("source.sections")
                .setId("envelope.ref.native_id + '#' + item.anchor")
                .addRules(MappingRule.newBuilder().addTextRules("page_title = title"))
                .addRules(MappingRule.newBuilder().setSelector("item.heading").setTargetPath("heading"))
                .addRules(MappingRule.newBuilder().setSelector("target.heading + ': ' + item.text")
                        .setTargetPath("text"))
                .addRules(MappingRule.newBuilder().setSelector("size(item.text)").setTargetPath("length"))
                .addRules(MappingRule.newBuilder().setSelector("envelope.ref.native_id")
                        .setTargetPath("origin.page_id"))
                .addRules(MappingRule.newBuilder().setSelector("envelope.revision_id")
                        .setTargetPath("origin.revision"))
                .addRules(MappingRule.newBuilder().setSelector("source.labels").setTargetPath("labels"))
                .addRules(MappingRule.newBuilder().setFilter("item.heading != 'Draft'")
                        .setSelector("source.edited").setTargetPath("edited"));
    }

    /**
     * A mapping of a page into exactly one {@code chunk}, with the page's native id.
     *
     * @return the definition
     */
    static Mapping.Builder whole() {
        return Mapping.newBuilder().setSourceType(PAGE)
                .setOutputKind(EntityKind.newBuilder().setKind("whole").setPayloadType(CHUNK))
                .setTypes(SEARCH_TYPES)
                .setId("envelope.ref.native_id")
                .addRules(MappingRule.newBuilder().addTextRules("page_title = title").addTextRules("text = body"));
    }

    /**
     * The projection of a page into a {@code summary}.
     *
     * @return the definition
     */
    static Projection.Builder summary() {
        return Projection.newBuilder().setSourceType(PAGE)
                .setOutputKind(EntityKind.newBuilder().setKind("summary").setPayloadType(SUMMARY))
                .setTypes(SEARCH_TYPES);
    }

    /**
     * A connector of kind {@code page} (a {@code fixtures.wiki.Page}) and
     * kind {@code note} (a Timestamp). Extract streams {@link #extractFrames};
     * Fetch answers {@link #fetched}, or NOT_FOUND when it is unset.
     */
    static final class WikiConnector extends ConnectorServiceGrpc.ConnectorServiceImplBase {

        /** The frames the next Extract streams. */
        volatile List<ExtractEvent> extractFrames = List.of();
        /** What Fetch answers; unset = NOT_FOUND. */
        volatile Entity fetched;
        /** When true, the connector describes a page whose sections are named {@code parts}. */
        volatile boolean renamed;
        /** Every Fetch received, in order. */
        final List<FetchRequest> fetches = new CopyOnWriteArrayList<>();
        private final boolean revisionFetch;

        /**
         * Creates the connector.
         *
         * @param revisionFetch true when a page can be fetched at a past revision
         */
        WikiConnector(boolean revisionFetch) {
            this.revisionFetch = revisionFetch;
        }

        @Override
        public void describe(DescribeRequest request, StreamObserver<DescribeResponse> observer) {
            ActionSupport extract = ActionSupport.newBuilder().setAction(Action.ACTION_EXTRACT).build();
            ActionSupport fetch = ActionSupport.newBuilder().setAction(Action.ACTION_FETCH).build();
            observer.onNext(DescribeResponse.newBuilder().setConnector(ConnectorDescriptor.newBuilder()
                    .setConnectorId("fake").setDisplayName("Fake").setVersion("1")
                    .setSettingsType("google.protobuf.Duration").setSecretsType("google.protobuf.Timestamp")
                    .setTypes(renamed ? WIKI_TYPES_RENAMED : WIKI_TYPES)
                    .addKinds(EntityKind.newBuilder().setKind("page").setPayloadType(PAGE).setTopLevel(true)
                            .addActions(extract).addActions(fetch)
                            .setCapabilities(KindCapabilities.newBuilder().setSupportsRevisionFetch(revisionFetch)))
                    .addKinds(EntityKind.newBuilder().setKind("note").setPayloadType("google.protobuf.Timestamp")
                            .setTopLevel(true).addActions(extract))).build());
            observer.onCompleted();
        }

        @Override
        public void extract(ExtractRequest request, StreamObserver<ExtractResponse> observer) {
            extractFrames.forEach(frame -> observer.onNext(ExtractResponse.newBuilder().setEvent(frame).build()));
            observer.onCompleted();
        }

        @Override
        public void fetch(FetchRequest request, StreamObserver<FetchResponse> observer) {
            fetches.add(request);
            Entity entity = fetched;
            if (entity == null) {
                observer.onError(Status.NOT_FOUND.withDescription("no such entity").asRuntimeException());
                return;
            }
            observer.onNext(FetchResponse.newBuilder().setFrame(FetchFrame.newBuilder().setEntity(entity)).build());
            observer.onCompleted();
        }
    }
}
