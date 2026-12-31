package ai.pipestream.integration.host;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ActionSupport;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.CatalogServiceGrpc;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliverResponse;
import ai.pipestream.integration.v1.DeliveryAck;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.DescribeResponse;
import ai.pipestream.integration.v1.DescribeSinkRequest;
import ai.pipestream.integration.v1.DescribeSinkResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.ExtractResponse;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.GetLineageRequest;
import ai.pipestream.integration.v1.GetTransformRequest;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.LineageDirection;
import ai.pipestream.integration.v1.ListTransformsRequest;
import ai.pipestream.integration.v1.MapEntityRequest;
import ai.pipestream.integration.v1.MapEntityResponse;
import ai.pipestream.integration.v1.Mapping;
import ai.pipestream.integration.v1.MappingRule;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.ProducerKind;
import ai.pipestream.integration.v1.ProjectEntityRequest;
import ai.pipestream.integration.v1.ProjectEntityResponse;
import ai.pipestream.integration.v1.Projection;
import ai.pipestream.integration.v1.PutSinkBindingRequest;
import ai.pipestream.integration.v1.PutTransformRequest;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import ai.pipestream.integration.v1.RegisterSinkRequest;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.SinkDescriptor;
import ai.pipestream.integration.v1.SinkServiceGrpc;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.Transform;
import ai.pipestream.integration.v1.TransformCompleted;
import ai.pipestream.integration.v1.TransformInput;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import ai.pipestream.server.GrpcTransport;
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
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Duration;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Struct;
import com.google.protobuf.Timestamp;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * MapEntity and ProjectEntity of the core process, over its SQLite stores:
 * transforms stored through CatalogService, a connector and a sink reached
 * over the network, and types no class of the build is generated from.
 */
class TransformHostTest {

    private static final GrpcTransport TRANSPORT = GrpcTransport.from(
            Map.of(GrpcTransport.ENV_SECURITY, "plaintext"));
    private static final Timestamp READ_AT = Timestamp.newBuilder().setSeconds(1_700_000_000L).build();
    private static final String PAGE = "fixtures.wiki.Page";
    private static final String LINE = "fixtures.search.Line";
    private static final String CARD = "fixtures.search.Card";

    private static final FileDescriptorProto WIKI_FILE = FileDescriptorProto.newBuilder()
            .setName("fixtures/wiki.proto").setPackage("fixtures.wiki").setSyntax("proto3")
            .addMessageType(DescriptorProto.newBuilder().setName("Page").addField(string("title", 1))
                    .addField(string("paragraphs", 2).setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)))
            .build();
    private static final FileDescriptorProto SEARCH_FILE = FileDescriptorProto.newBuilder()
            .setName("fixtures/search.proto").setPackage("fixtures.search").setSyntax("proto3")
            .addDependency("ai/protomolt/proto/projection/v1/projection.proto")
            .addMessageType(DescriptorProto.newBuilder().setName("Line").addField(string("page", 1))
                    .addField(string("text", 2)))
            .addMessageType(DescriptorProto.newBuilder().setName("Card")
                    .setOptions(MessageOptions.newBuilder().setExtension(ProjectionProto.sources,
                            ProjectionSources.newBuilder().addSource(PAGE).build()))
                    .addField(string("title", 1).setOptions(FieldOptions.newBuilder()
                            .setExtension(ProjectionProto.from, FieldProjection.newBuilder()
                                    .setPaths(ProjectionPaths.newBuilder().addPath("title")).build())))
                    .addField(FieldDescriptorProto.newBuilder().setName("paragraphs").setNumber(2)
                            .setType(FieldDescriptorProto.Type.TYPE_INT64)
                            .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                            .setOptions(FieldOptions.newBuilder().setExtension(ProjectionProto.from,
                                    FieldProjection.newBuilder().setCel("size(source.paragraphs)").build()))))
            .build();
    private static final FileDescriptorSet WIKI_TYPES = FileDescriptorSet.newBuilder().addFile(WIKI_FILE)
            .addFile(Duration.getDescriptor().getFile().toProto())
            .addFile(Timestamp.getDescriptor().getFile().toProto()).build();
    private static final FileDescriptorSet SEARCH_TYPES = FileDescriptorSet.newBuilder().addFile(SEARCH_FILE)
            .addFile(ProjectionProto.getDescriptor().toProto())
            .addFile(DescriptorProtos.getDescriptor().toProto())
            .addFile(Struct.getDescriptor().getFile().toProto()).build();

    @TempDir
    Path dir;

    private final String key = randomKey();
    private final BlockingQueue<DeliverRequest> delivered = new LinkedBlockingQueue<>();
    private volatile List<ExtractEvent> frames = List.of();
    private Server source;
    private IntegrationHost host;
    private ManagedChannel channel;

    private static FieldDescriptorProto.Builder string(String name, int number) {
        return FieldDescriptorProto.newBuilder().setName(name).setNumber(number)
                .setType(FieldDescriptorProto.Type.TYPE_STRING).setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL);
    }

    /** A connector of pages and a sink that acks every delivery, then the core with the connection and a binding. */
    @BeforeEach
    void start() throws Exception {
        source = TRANSPORT.server(0).addService(new ConnectorServiceGrpc.ConnectorServiceImplBase() {
            @Override
            public void describe(DescribeRequest request, StreamObserver<DescribeResponse> observer) {
                observer.onNext(DescribeResponse.newBuilder().setConnector(ConnectorDescriptor.newBuilder()
                        .setConnectorId("fake").setDisplayName("Fake").setVersion("1")
                        .setSettingsType("google.protobuf.Duration").setSecretsType("google.protobuf.Timestamp")
                        .setTypes(WIKI_TYPES)
                        .addKinds(EntityKind.newBuilder().setKind("page").setTopLevel(true).setPayloadType(PAGE)
                                .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_EXTRACT)))).build());
                observer.onCompleted();
            }

            @Override
            public void extract(ExtractRequest request, StreamObserver<ExtractResponse> observer) {
                frames.forEach(frame -> observer.onNext(ExtractResponse.newBuilder().setEvent(frame).build()));
                observer.onCompleted();
            }
        }).addService(new SinkServiceGrpc.SinkServiceImplBase() {
            @Override
            public void describeSink(DescribeSinkRequest request, StreamObserver<DescribeSinkResponse> observer) {
                observer.onNext(DescribeSinkResponse.newBuilder().setSink(SinkDescriptor.newBuilder()
                        .setSinkId("files").setDisplayName("Files").setSettingsType("google.protobuf.Duration")
                        .setSecretsType("google.protobuf.Timestamp").setTypes(WIKI_TYPES)).build());
                observer.onCompleted();
            }

            @Override
            public StreamObserver<DeliverRequest> deliver(StreamObserver<DeliverResponse> observer) {
                return new StreamObserver<>() {
                    @Override
                    public void onNext(DeliverRequest request) {
                        delivered.add(request);
                        observer.onNext(DeliverResponse.newBuilder().setDeliveryId(request.getDeliveryId())
                                .setAck(DeliveryAck.newBuilder().setReceipt("kept")).build());
                    }

                    @Override
                    public void onError(Throwable failure) {
                        // the core closed the stream
                    }

                    @Override
                    public void onCompleted() {
                        observer.onCompleted();
                    }
                };
            }
        }).build().start();
        startHost();
        String endpoint = "localhost:" + source.getPort();
        catalog().registerConnector(RegisterConnectorRequest.newBuilder().setEndpoint(endpoint).build());
        catalog().createConnection(CreateConnectionRequest.newBuilder().setConnection(Connection.newBuilder()
                .setConnectionId("conn-1").setConnectorId("fake").setDisplayName("Fake one")
                .setSettings(Any.pack(Duration.getDefaultInstance()))
                .setSecrets(Any.pack(Timestamp.newBuilder().setSeconds(42).build()))).build());
        catalog().registerSink(RegisterSinkRequest.newBuilder().setEndpoint(endpoint).build());
        catalog().putSinkBinding(PutSinkBindingRequest.newBuilder().setBinding(SinkBinding.newBuilder()
                .setBindingId("files-conn-1").setSinkId("files").setConnectionId("conn-1")
                .setSettings(Any.pack(Duration.newBuilder().setSeconds(5).build()))).build());
    }

    @AfterEach
    void stop() throws Exception {
        stopHost();
        source.shutdownNow().awaitTermination();
    }

    private void startHost() throws Exception {
        host = IntegrationHost.start(new HostSettings(0, store("ledger"), 2, store("catalog"), store("runs"),
                HostSettings.DEFAULT_RUN_LOG_FRAMES, HostSettings.DEFAULT_RUN_RETENTION,
                HostSettings.DEFAULT_DELIVERIES_IN_FLIGHT, store("payloads"), key,
                TRANSPORT));
        channel = TRANSPORT.channel("localhost:" + host.port()).build();
    }

    private void stopHost() throws Exception {
        channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        host.close();
    }

    private String store(String name) {
        return "jdbc:sqlite:" + dir.resolve(name + ".db");
    }

    private static String randomKey() {
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        return Base64.getEncoder().encodeToString(key);
    }

    private CatalogServiceGrpc.CatalogServiceBlockingStub catalog() {
        return CatalogServiceGrpc.newBlockingStub(channel);
    }

    private EntityServiceGrpc.EntityServiceBlockingStub entities() {
        return EntityServiceGrpc.newBlockingStub(channel);
    }

    private static EntityRef ref(String producer, String kind, String nativeId) {
        return EntityRef.newBuilder().setConnectorId(producer).setConnectionId("conn-1").setKind(kind)
                .setNativeId(nativeId).build();
    }

    private static Descriptor type(FileDescriptorProto file, String name, FileDescriptor... dependencies)
            throws Exception {
        return FileDescriptor.buildFrom(file, dependencies).findMessageTypeByName(name);
    }

    /** Runs one Extract pass that reads a page at a revision, to its end. */
    private void extract(String nativeId, String revisionId, String title, String... paragraphs) throws Exception {
        Descriptor page = type(WIKI_FILE, "Page");
        DynamicMessage.Builder payload = DynamicMessage.newBuilder(page)
                .setField(page.findFieldByName("title"), title);
        for (String paragraph : paragraphs) {
            payload.addRepeatedField(page.findFieldByName("paragraphs"), paragraph);
        }
        frames = List.of(ExtractEvent.newBuilder().setChange(Change.newBuilder().setChangeId(nativeId)
                .setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT).setSource(ChangeSource.CHANGE_SOURCE_CRAWL)
                .setOccurredAt(READ_AT).setEntity(Entity.newBuilder().setRef(ref("fake", "page", nativeId))
                        .setRevisionId(revisionId).setObservedAt(READ_AT)
                        .setPayload(Any.newBuilder().setTypeUrl("type.googleapis.com/" + PAGE)
                                .setValue(payload.build().toByteString())))).build(),
                ExtractEvent.newBuilder().setPassCompleted(PassCompleted.getDefaultInstance()).build());
        String run = entities().startExtract(StartExtractRequest.newBuilder().setConnectionId("conn-1").build())
                .getRun().getRunId();
        List<WatchRunResponse> log = new ArrayList<>();
        entities().withDeadlineAfter(30, TimeUnit.SECONDS).watchRun(WatchRunRequest.newBuilder().setRunId(run)
                .build()).forEachRemaining(log::add);
        assertThat(log.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
    }

    private static Mapping.Builder lines() {
        return Mapping.newBuilder().setSourceType(PAGE)
                .setOutputKind(EntityKind.newBuilder().setKind("line").setPayloadType(LINE)).setTypes(SEARCH_TYPES)
                .setFanOut("source.paragraphs").setId("envelope.ref.native_id + '/' + item")
                .addRules(MappingRule.newBuilder().addTextRules("page = title"))
                .addRules(MappingRule.newBuilder().setSelector("item.upperAscii()").setTargetPath("text"));
    }

    private Transform put(Transform.Builder transform) {
        return catalog().putTransform(PutTransformRequest.newBuilder().setTransform(transform).build())
                .getTransform();
    }

    private List<MapEntityResponse> map(String nativeId, String revisionId) {
        List<MapEntityResponse> frames = new ArrayList<>();
        entities().mapEntity(MapEntityRequest.newBuilder().setTransformId("page-lines").setRecord(true)
                .setInput(input(nativeId, revisionId)).build()).forEachRemaining(frames::add);
        return frames;
    }

    private static TransformInput input(String nativeId, String revisionId) {
        return TransformInput.newBuilder().setRevision(EntityRevision.newBuilder()
                .setRef(ref("fake", "page", nativeId)).setRevisionId(revisionId)).build();
    }

    private static List<String> changes(List<MapEntityResponse> frames) {
        return frames.stream().filter(MapEntityResponse::hasChange).map(frame -> frame.getChange().getOperation()
                .name().substring("CHANGE_OPERATION_".length()) + " "
                + frame.getChange().getEntity().getRef().getNativeId()).toList();
    }

    private Asset row(EntityRef ref) {
        return LedgerServiceGrpc.newBlockingStub(channel).getAsset(GetAssetRequest.newBuilder().setRef(ref).build())
                .getAsset();
    }

    private static Object field(Any payload, Descriptor type, String name) throws Exception {
        return DynamicMessage.parseFrom(type, payload.getValue()).getField(type.findFieldByName(name));
    }

    /** Waits for the deliveries of the derived entities named, as "OPERATION native id" by kind. */
    private Map<String, DeliverRequest> deliveries(String... wanted) throws Exception {
        Map<String, DeliverRequest> got = new HashMap<>();
        while (!got.keySet().containsAll(List.of(wanted))) {
            DeliverRequest next = delivered.poll(30, TimeUnit.SECONDS);
            assertThat(next).as("deliveries still missing of " + List.of(wanted) + " after " + got.keySet())
                    .isNotNull();
            Change change = next.getChange();
            got.put(change.getOperation().name().substring("CHANGE_OPERATION_".length()) + " "
                    + change.getEntity().getRef().getKind() + " " + change.getEntity().getRef().getNativeId(), next);
        }
        return got;
    }

    @Test
    void aTransformThatDoesNotCompileIsRefusedWhenItIsPut() {
        StatusRuntimeException selector = assertThrows(StatusRuntimeException.class, () -> put(Transform
                .newBuilder().setTransformId("page-lines").setMapping(lines().setRules(1, MappingRule.newBuilder()
                        .setSelector("item.upper()").setTargetPath("text")))));
        StatusRuntimeException types = assertThrows(StatusRuntimeException.class, () -> put(Transform.newBuilder()
                .setTransformId("page-lines").setMapping(lines().clearTypes())));
        StatusRuntimeException projection = assertThrows(StatusRuntimeException.class, () -> put(Transform
                .newBuilder().setTransformId("page-card").setProjection(Projection.newBuilder().setSourceType(PAGE)
                        .setOutputKind(EntityKind.newBuilder().setKind("card").setPayloadType(LINE))
                        .setTypes(SEARCH_TYPES))));

        assertThat(selector.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(selector.getStatus().getDescription()).contains("rule 2 selector does not compile");
        assertThat(types.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(types.getStatus().getDescription()).contains(LINE);
        assertThat(projection.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(projection.getStatus().getDescription()).contains("(ai.protomolt.proto.projection.v1.sources)");
        assertThat(catalog().listTransforms(ListTransformsRequest.getDefaultInstance()).getTransformsList())
                .isEmpty();
        assertThat(assertThrows(StatusRuntimeException.class, () -> catalog().getTransform(GetTransformRequest
                .newBuilder().setTransformId("page-lines").build())).getStatus().getCode())
                .isEqualTo(Status.Code.NOT_FOUND);
    }

    @Test
    void storedTransformsMapAndProjectARecordedPageAndTheOutputsAreRecordedAndDelivered() throws Exception {
        Transform lines = put(Transform.newBuilder().setTransformId("page-lines").setMapping(lines()));
        Transform card = put(Transform.newBuilder().setTransformId("page-card").setProjection(Projection
                .newBuilder().setSourceType(PAGE).setTypes(SEARCH_TYPES)
                .setOutputKind(EntityKind.newBuilder().setKind("card").setPayloadType(CARD))));
        extract("P1", "v1", "Home", "alpha", "beta");
        Descriptor line = type(SEARCH_FILE, "Line", ProjectionProto.getDescriptor());
        Descriptor cardType = type(SEARCH_FILE, "Card", ProjectionProto.getDescriptor());

        List<MapEntityResponse> mapped = map("P1", "v1");
        List<ProjectEntityResponse> projected = new ArrayList<>();
        entities().projectEntity(ProjectEntityRequest.newBuilder().setTransformId("page-card").setRecord(true)
                .setInput(input("P1", "v1")).build()).forEachRemaining(projected::add);

        assertThat(changes(mapped)).containsExactly("UPSERT P1/alpha", "UPSERT P1/beta");
        assertThat(mapped.getLast().getCompleted()).isEqualTo(TransformCompleted.newBuilder().setInputs(1)
                .setOutputs(2).build());
        Entity alpha = mapped.getFirst().getChange().getEntity();
        assertThat(alpha.getRef()).isEqualTo(ref("page-lines", "line", "P1/alpha"));
        assertThat(field(alpha.getPayload(), line, "page")).isEqualTo("Home");
        assertThat(field(alpha.getPayload(), line, "text")).isEqualTo("ALPHA");
        assertThat(alpha.getLineage().getProducerKind()).isEqualTo(ProducerKind.PRODUCER_KIND_MAPPING);
        assertThat(alpha.getLineage().getProducerVersion()).isEqualTo(lines.getFingerprint());
        assertThat(row(alpha.getRef()).getRevisionId()).isEqualTo(alpha.getRevisionId());
        assertThat(projected).hasSize(2);
        Entity summary = projected.getFirst().getChange().getEntity();
        assertThat(summary.getRef()).isEqualTo(ref("page-card", "card", "P1"));
        assertThat(field(summary.getPayload(), cardType, "title")).isEqualTo("Home");
        assertThat(field(summary.getPayload(), cardType, "paragraphs")).isEqualTo(2L);
        assertThat(summary.getLineage().getProducerKind()).isEqualTo(ProducerKind.PRODUCER_KIND_PROJECTION);
        assertThat(summary.getLineage().getProducerVersion()).isEqualTo(card.getFingerprint());
        assertThat(projected.getLast().getCompleted()).isEqualTo(TransformCompleted.newBuilder().setInputs(1)
                .setOutputs(1).build());
        assertThat(row(summary.getRef()).getLineage()).isEqualTo(summary.getLineage());
        assertThat(entities().getLineage(GetLineageRequest.newBuilder().setRevision(input("P1", "v1").getRevision())
                .setDirection(LineageDirection.LINEAGE_DIRECTION_DOWNSTREAM).build()).getEdgesList())
                .extracting(edge -> edge.getDerived().getRef().getKind() + " "
                        + edge.getDerived().getRef().getNativeId())
                .containsExactlyInAnyOrder("line P1/alpha", "line P1/beta", "card P1");
        Map<String, DeliverRequest> first = deliveries("UPSERT line P1/alpha", "UPSERT line P1/beta",
                "UPSERT card P1");
        assertThat(first.get("UPSERT line P1/alpha").getChange().getEntity().getPayload())
                .isEqualTo(alpha.getPayload());
        assertThat(first.get("UPSERT card P1").getChange().getEntity().getLineage())
                .isEqualTo(summary.getLineage());

        stopHost();
        startHost();

        List<MapEntityResponse> replayed = map("P1", "v1");
        assertThat(changes(replayed)).containsExactly("UPSERT P1/alpha", "UPSERT P1/beta");
        assertThat(replayed.getFirst().getChange().getEntity().getRevisionId()).isEqualTo(alpha.getRevisionId());
        assertThat(replayed.getFirst().getChange().getRowVersion()).as("a replay after a restart").isZero();

        extract("P1", "v2", "Home", "beta", "gamma");
        List<MapEntityResponse> next = map("P1", "v2");

        assertThat(changes(next)).containsExactly("UPSERT P1/beta", "UPSERT P1/gamma", "DELETE P1/alpha");
        assertThat(next.getLast().getCompleted()).isEqualTo(TransformCompleted.newBuilder().setInputs(1)
                .setOutputs(2).setSuperseded(1).build());
        assertThat(row(alpha.getRef()).hasDeletedAt()).isTrue();
        assertThat(row(ref("page-lines", "line", "P1/gamma")).hasDeletedAt()).isFalse();
        assertThat(deliveries("DELETE line P1/alpha", "UPSERT line P1/gamma")).containsKey("DELETE line P1/alpha");
    }
}
