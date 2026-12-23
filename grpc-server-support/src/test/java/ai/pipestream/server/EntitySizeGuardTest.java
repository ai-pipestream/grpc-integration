package ai.pipestream.server;

import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.DiscoverRequest;
import ai.pipestream.integration.v1.DiscoverResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityError;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.ExtractResponse;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.WatchChangesRequest;
import ai.pipestream.integration.v1.WatchChangesResponse;
import com.google.rpc.Code;
import com.google.rpc.ErrorInfo;
import io.grpc.Channel;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The guard on a connector whose own limit is 10,000 bytes, in process, where gRPC enforces no size. */
class EntitySizeGuardTest {

    private static final int OWN_LIMIT = 10_000;

    /** What the next stream sends. */
    private List<ExtractEvent> events = List.of();
    private Server server;
    private ManagedChannel channel;

    @BeforeEach
    void start() throws Exception {
        String name = InProcessServerBuilder.generateName();
        EntitySizeGuard guard = new EntitySizeGuard(GrpcTransport.from(
                Map.of(GrpcTransport.ENV_SECURITY, "plaintext",
                        GrpcTransport.ENV_MAX_MESSAGE_BYTES, Integer.toString(OWN_LIMIT))));
        server = InProcessServerBuilder.forName(name).directExecutor()
                .addService(ServerInterceptors.intercept(new ConnectorServiceGrpc.ConnectorServiceImplBase() {
                    @Override
                    public void discover(DiscoverRequest request, StreamObserver<DiscoverResponse> observer) {
                        observer.onNext(DiscoverResponse.newBuilder().setEntity(entity("space", "S1", 50_000)).build());
                        observer.onCompleted();
                    }

                    @Override
                    public void extract(ExtractRequest request, StreamObserver<ExtractResponse> observer) {
                        events.forEach(event -> observer.onNext(ExtractResponse.newBuilder().setEvent(event).build()));
                        observer.onCompleted();
                    }

                    @Override
                    public StreamObserver<WatchChangesRequest> watchChanges(
                            StreamObserver<WatchChangesResponse> observer) {
                        long sequence = 0;
                        for (ExtractEvent event : events) {
                            observer.onNext(WatchChangesResponse.newBuilder().setEvent(event)
                                    .setSequence(++sequence).build());
                        }
                        observer.onCompleted();
                        return new Ignored<>();
                    }
                }, guard)).build().start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
    }

    @AfterEach
    void stop() {
        channel.shutdownNow();
        server.shutdownNow();
    }

    private static class Ignored<T> implements StreamObserver<T> {

        @Override
        public void onNext(T value) {
        }

        @Override
        public void onError(Throwable failure) {
        }

        @Override
        public void onCompleted() {
        }
    }

    private static EntityRef ref(String kind, String nativeId) {
        return EntityRef.newBuilder().setConnectorId("fake").setConnectionId("c1").setKind(kind)
                .setNativeId(nativeId).build();
    }

    private static Entity entity(String kind, String nativeId, int titleSize) {
        return Entity.newBuilder().setRef(ref(kind, nativeId)).setTitle("t".repeat(titleSize)).build();
    }

    private static ExtractEvent change(String kind, String nativeId, int titleSize) {
        return change(kind, nativeId, titleSize, ChangeSource.CHANGE_SOURCE_CRAWL);
    }

    private static ExtractEvent change(String kind, String nativeId, int titleSize, ChangeSource source) {
        return ExtractEvent.newBuilder().setChange(Change.newBuilder().setSource(source)
                .setEntity(entity(kind, nativeId, titleSize))).build();
    }

    /** A change of an entity in a space. */
    private static ExtractEvent changeIn(String space, String kind, String nativeId, int titleSize,
            ChangeSource source) {
        return ExtractEvent.newBuilder().setChange(Change.newBuilder().setSource(source)
                .setEntity(entity(kind, nativeId, titleSize).toBuilder().setScope(ref("space", space)))).build();
    }

    private static ExtractEvent pageIn(String space, String nativeId, int titleSize) {
        return changeIn(space, "page", nativeId, titleSize, ChangeSource.CHANGE_SOURCE_CRAWL);
    }

    /** The marker of a space. */
    private static ExtractEvent scopeCompleted(String space, Map<String, Long> counts) {
        return ExtractEvent.newBuilder().setScopeCompleted(ScopeCompleted.newBuilder().setScope(ref("space", space))
                .addEnumeratedKinds("page").setCursor("after " + space).putAllEntityCounts(counts)).build();
    }

    /** The marker of what belongs to no space. */
    private static ExtractEvent connectionCompleted(Map<String, Long> counts) {
        return ExtractEvent.newBuilder().setScopeCompleted(ScopeCompleted.newBuilder().addEnumeratedKinds("space")
                .putAllEntityCounts(counts)).build();
    }

    private static ExtractEvent passCompleted(int errors, Map<String, Long> counts) {
        return ExtractEvent.newBuilder().setPassCompleted(PassCompleted.newBuilder().setErrors(errors)
                .putAllEntityCounts(counts).setFull(true)).build();
    }

    private Channel withHeader(String value) {
        Metadata headers = new Metadata();
        headers.put(GrpcTransport.MAX_MESSAGE_BYTES, value);
        return ClientInterceptors.intercept(channel, MetadataUtils.newAttachHeadersInterceptor(headers));
    }

    private static List<ExtractEvent> extract(Channel channel) {
        List<ExtractEvent> received = new ArrayList<>();
        ConnectorServiceGrpc.newBlockingStub(channel).extract(ExtractRequest.getDefaultInstance())
                .forEachRemaining(frame -> received.add(frame.getEvent()));
        return received;
    }

    private static List<WatchChangesResponse> watch(Channel channel) throws Exception {
        List<WatchChangesResponse> received = new ArrayList<>();
        CompletableFuture<List<WatchChangesResponse>> done = new CompletableFuture<>();
        ConnectorServiceGrpc.newStub(channel).watchChanges(new StreamObserver<>() {
            @Override
            public void onNext(WatchChangesResponse frame) {
                received.add(frame);
            }

            @Override
            public void onError(Throwable failure) {
                done.completeExceptionally(failure);
            }

            @Override
            public void onCompleted() {
                done.complete(received);
            }
        });
        return done.get(10, TimeUnit.SECONDS);
    }

    private static ErrorInfo info(EntityError error) throws Exception {
        assertThat(error.getStatus().getCode()).isEqualTo(Code.RESOURCE_EXHAUSTED_VALUE);
        ErrorInfo info = error.getStatus().getDetails(0).unpack(ErrorInfo.class);
        assertThat(info.getDomain()).isEqualTo("integration.pipestream.ai");
        assertThat(info.getReason()).isEqualTo("ENTITY_TOO_LARGE");
        return info;
    }

    @Test
    void anOversizeChangeOfAnExtractBecomesAnEntityErrorAndThePassCountsItAsOne() throws Exception {
        ExtractEvent scope = ExtractEvent.newBuilder().setScopeCompleted(ScopeCompleted.newBuilder()
                .setScope(ref("space", "S1")).addEnumeratedKinds("page")).build();
        ExtractEvent denied = ExtractEvent.newBuilder().setEntityError(EntityError.newBuilder()
                .setRef(ref("page", "P9"))).build();
        // Every change of an Extract belongs to its pass, one marked as an event too.
        events = List.of(change("space", "S1", 10), change("page", "P1", 10), change("page", "P2", 20_000),
                change("page", "P3", 20_000, ChangeSource.CHANGE_SOURCE_EVENT), denied, scope,
                passCompleted(1, Map.of("space", 1L, "page", 3L)));
        int size = ExtractResponse.newBuilder().setEvent(events.get(2)).build().getSerializedSize();

        List<ExtractEvent> received = extract(channel);

        assertThat(received).hasSize(7);
        assertThat(received.subList(0, 2)).isEqualTo(events.subList(0, 2));
        EntityError error = received.get(2).getEntityError();
        assertThat(error.getRef()).isEqualTo(ref("page", "P2"));
        assertThat(error.getStatus().getMessage()).isEqualTo("page P2 takes a message of " + size
                + " bytes, over the limit of 10000 bytes");
        assertThat(info(error).getMetadataMap()).isEqualTo(Map.of("size_bytes", Integer.toString(size),
                "limit_bytes", "10000"));
        assertThat(received.get(3).getEntityError().getRef()).isEqualTo(ref("page", "P3"));
        assertThat(received.subList(4, 6)).isEqualTo(events.subList(4, 6));
        assertThat(received.get(6)).isEqualTo(passCompleted(3, Map.of("space", 1L, "page", 1L)));
    }

    @Test
    void theMarkerOfEachScopeAndOfThePassCountWhatWasSentOfTheirs() {
        events = List.of(change("space", "S1", 10), change("space", "S2", 20_000),
                connectionCompleted(Map.of("space", 2L)),
                // The pages of the two spaces are interleaved, as of a connector that sweeps them side by side.
                pageIn("S1", "P1", 10), pageIn("S2", "P2", 20_000), pageIn("S1", "P3", 20_000),
                pageIn("S2", "P4", 20_000), pageIn("S2", "P5", 10),
                changeIn("S2", "attachment", "A1", 10, ChangeSource.CHANGE_SOURCE_CRAWL),
                scopeCompleted("S1", Map.of("page", 2L)),
                scopeCompleted("S2", Map.of("page", 3L, "attachment", 1L)),
                pageIn("S3", "P6", 10), scopeCompleted("S3", Map.of("page", 1L)),
                passCompleted(0, Map.of("space", 2L, "page", 6L, "attachment", 1L)));

        List<ExtractEvent> received = extract(channel);

        assertThat(received).hasSameSizeAs(events);
        assertThat(received.stream().filter(ExtractEvent::hasEntityError)
                .map(event -> event.getEntityError().getRef().getNativeId())).containsExactly("S2", "P2", "P3", "P4");
        assertThat(received.get(2)).isEqualTo(connectionCompleted(Map.of("space", 1L)));
        assertThat(received.get(9)).isEqualTo(scopeCompleted("S1", Map.of("page", 1L)));
        assertThat(received.get(10)).isEqualTo(scopeCompleted("S2", Map.of("page", 1L, "attachment", 1L)));
        assertThat(received.get(12)).isEqualTo(events.get(12));
        assertThat(received.get(13)).isEqualTo(passCompleted(4, Map.of("space", 1L, "page", 3L, "attachment", 1L)));
    }

    @Test
    void aMarkerThatNamesNoCountOfTheKindGetsNone() {
        events = List.of(pageIn("S1", "P1", 20_000), scopeCompleted("S1", Map.of("attachment", 4L)),
                passCompleted(0, Map.of("attachment", 4L)));

        List<ExtractEvent> received = extract(channel);

        assertThat(received.get(1)).isEqualTo(events.get(1));
        assertThat(received.get(2)).isEqualTo(passCompleted(1, Map.of("attachment", 4L)));
    }

    @Test
    void aWatchCorrectsTheMarkersOfAScopeForTheirOwnPassAndNotForEvents() throws Exception {
        events = List.of(pageIn("S1", "P1", 20_000), pageIn("S1", "P2", 10),
                scopeCompleted("S1", Map.of("page", 2L)), passCompleted(0, Map.of("page", 2L)),
                changeIn("S1", "page", "P3", 20_000, ChangeSource.CHANGE_SOURCE_EVENT),
                scopeCompleted("S1", Map.of("page", 5L)), passCompleted(0, Map.of("page", 5L)),
                // A sweep that was cut short sends no marker.
                pageIn("S1", "P4", 20_000), passCompleted(0, Map.of("page", 1L)),
                scopeCompleted("S1", Map.of("page", 7L)), passCompleted(0, Map.of("page", 7L)));

        List<ExtractEvent> received = watch(channel).stream().map(WatchChangesResponse::getEvent).toList();

        assertThat(received.get(2)).isEqualTo(scopeCompleted("S1", Map.of("page", 1L)));
        assertThat(received.get(3)).isEqualTo(passCompleted(1, Map.of("page", 1L)));
        assertThat(received.get(4).hasEntityError()).isTrue();
        assertThat(received.subList(5, 7)).isEqualTo(events.subList(5, 7));
        assertThat(received.get(8)).isEqualTo(passCompleted(1, Map.of("page", 0L)));
        assertThat(received.subList(9, 11)).isEqualTo(events.subList(9, 11));
    }

    @Test
    void aChangeOfExactlyTheLimitPasses() {
        int overhead = ExtractResponse.newBuilder().setEvent(change("page", "P1", 9_900)).build()
                .getSerializedSize() - 9_900;
        events = List.of(change("page", "P1", OWN_LIMIT - overhead), change("page", "P2", OWN_LIMIT - overhead + 1));
        assertThat(ExtractResponse.newBuilder().setEvent(events.getFirst()).build().getSerializedSize())
                .isEqualTo(OWN_LIMIT);

        List<ExtractEvent> received = extract(channel);

        assertThat(received.getFirst()).isEqualTo(events.getFirst());
        assertThat(received.get(1).hasEntityError()).isTrue();
    }

    @Test
    void aWatchKeepsTheSequencesAndCorrectsEachPassForItsOwnChanges() throws Exception {
        events = List.of(change("page", "P1", 20_000), change("page", "P2", 10),
                passCompleted(0, Map.of("page", 2L)),
                change("page", "P3", 20_000, ChangeSource.CHANGE_SOURCE_EVENT),
                passCompleted(0, Map.of("page", 5L)),
                change("group", "G1", 20_000), change("group", "G2", 20_000),
                passCompleted(1, Map.of("group", 2L)));

        List<WatchChangesResponse> received = watch(channel);

        assertThat(received).extracting(WatchChangesResponse::getSequence)
                .containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L);
        assertThat(received).extracting(frame -> frame.getEvent().hasEntityError())
                .containsExactly(true, false, false, true, false, true, true, false);
        info(received.getFirst().getEvent().getEntityError());
        assertThat(received.get(3).getEvent().getEntityError().getRef()).isEqualTo(ref("page", "P3"));
        assertThat(received.get(2).getEvent()).isEqualTo(passCompleted(1, Map.of("page", 1L)));
        assertThat(received.get(4).getEvent()).isEqualTo(events.get(4));
        assertThat(received.get(7).getEvent()).isEqualTo(passCompleted(3, Map.of("group", 0L)));
    }

    @Test
    void theSmallerOfTheCallersLimitAndTheProcesssOwnApplies() throws Exception {
        events = List.of(change("page", "P1", 5_000), change("page", "P2", 20_000));

        List<ExtractEvent> smallCaller = extract(withHeader("2000"));
        List<ExtractEvent> largeCaller = extract(withHeader("2147483647"));
        List<ExtractEvent> beyondAnInt = extract(withHeader("4294967296"));

        assertThat(info(smallCaller.getFirst().getEntityError()).getMetadataOrThrow("limit_bytes")).isEqualTo("2000");
        assertThat(smallCaller.get(1).hasEntityError()).isTrue();
        assertThat(largeCaller.getFirst()).isEqualTo(events.getFirst());
        assertThat(info(largeCaller.get(1).getEntityError()).getMetadataOrThrow("limit_bytes")).isEqualTo("10000");
        assertThat(beyondAnInt).isEqualTo(largeCaller);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "lots", "0", "-5", "99999999999999999999"})
    void aHeaderThatHoldsNoLimitLeavesTheProcesssOwn(String header) {
        events = List.of(change("page", "P1", 5_000), change("page", "P2", 20_000));

        List<ExtractEvent> received = extract(withHeader(header));

        assertThat(received.getFirst()).isEqualTo(events.getFirst());
        assertThat(received.get(1).hasEntityError()).isTrue();
    }

    @Test
    void otherRpcsPassUntouched() {
        assertThat(ConnectorServiceGrpc.newBlockingStub(channel).discover(DiscoverRequest.getDefaultInstance())
                .next().getEntity()).isEqualTo(entity("space", "S1", 50_000));
    }
}
