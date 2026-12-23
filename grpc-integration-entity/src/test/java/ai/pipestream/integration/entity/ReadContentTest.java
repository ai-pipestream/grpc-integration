package ai.pipestream.integration.entity;

import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ActionSupport;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.Content;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.DescribeResponse;
import ai.pipestream.integration.v1.DiscoverRequest;
import ai.pipestream.integration.v1.DiscoverResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.ExtractResponse;
import ai.pipestream.integration.v1.FetchCompleted;
import ai.pipestream.integration.v1.FetchFrame;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.FetchResponse;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.KindCapabilities;
import ai.pipestream.integration.v1.Lineage;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.ReadContentRequest;
import ai.pipestream.integration.v1.ReadContentResponse;
import ai.pipestream.integration.v1.RecordAssetRequest;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import com.google.rpc.ErrorInfo;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** ReadContent over a real catalog, ledger and payload store and a fake connector that streams content. */
class ReadContentTest {

    private static final FileDescriptorSet TYPES = FileDescriptorSet.newBuilder()
            .addFile(Duration.getDescriptor().getFile().toProto())
            .addFile(Timestamp.getDescriptor().getFile().toProto()).build();
    private static final Timestamp SECRET = Timestamp.newBuilder().setSeconds(4242).build();
    /** When every entity was read. */
    static final Timestamp READ_AT = Timestamp.newBuilder().setSeconds(1_800_000_000L).build();
    /** The size of the chunks the connector streams. */
    private static final int CHUNK = 1000;

    private final ContentConnector connector = new ContentConnector();
    private CoreFixture core;

    @BeforeEach
    void start() throws Exception {
        core = new CoreFixture(connector, SECRET, java.time.Duration.ofSeconds(5));
    }

    @AfterEach
    void stop() {
        core.close();
    }

    /**
     * What the source holds of one entity, or of one revision of it.
     *
     * @param entity the envelope Fetch answers
     * @param bytes the content
     * @param failAfterChunks when positive, Fetch fails with UNAVAILABLE after that many chunks
     * @param completed false when Fetch ends without its completed frame
     * @param declaredSha256 the digest the completed frame declares; null = the true one
     */
    record Upstream(Entity entity, ByteString bytes, int failAfterChunks, boolean completed,
            String declaredSha256) {

        Upstream(Entity entity, ByteString bytes) {
            this(entity, bytes, 0, true, null);
        }
    }

    /**
     * Kinds {@code file} (current revision only) and {@code page} (fetches a revision by id). Extract
     * streams {@link #extractFrames}; Fetch answers {@link #upstream} by native id, or by
     * {@code <native id>@<revision>} when the request names a revision, as an envelope, chunks of
     * {@value #CHUNK} bytes and a completed frame. Discover answers every entity of {@link #upstream}.
     */
    static final class ContentConnector extends ConnectorServiceGrpc.ConnectorServiceImplBase {

        final List<FetchRequest> fetches = new CopyOnWriteArrayList<>();
        /** The size of the chunks a Fetch sends. */
        volatile int chunk = CHUNK;
        final Map<String, Upstream> upstream = new ConcurrentHashMap<>();
        volatile List<ExtractEvent> extractFrames = List.of();

        @Override
        public void describe(DescribeRequest request, StreamObserver<DescribeResponse> observer) {
            observer.onNext(DescribeResponse.newBuilder().setConnector(ConnectorDescriptor.newBuilder()
                    .setConnectorId("fake").setDisplayName("Fake").setVersion("1")
                    .setSettingsType("google.protobuf.Duration").setSecretsType("google.protobuf.Timestamp")
                    .setTypes(TYPES)
                    .addKinds(EntityKind.newBuilder().setKind("file").setPayloadType("google.protobuf.Timestamp")
                            .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_EXTRACT))
                            .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_FETCH)))
                    .addKinds(EntityKind.newBuilder().setKind("page").setPayloadType("google.protobuf.Timestamp")
                            .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_EXTRACT))
                            .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_FETCH))
                            .setCapabilities(KindCapabilities.newBuilder().setSupportsRevisionFetch(true))))
                    .build());
            observer.onCompleted();
        }

        @Override
        public void extract(ExtractRequest request, StreamObserver<ExtractResponse> observer) {
            extractFrames.forEach(event -> observer.onNext(ExtractResponse.newBuilder().setEvent(event).build()));
            observer.onCompleted();
        }

        @Override
        public void discover(DiscoverRequest request, StreamObserver<DiscoverResponse> observer) {
            upstream.values().forEach(held -> observer.onNext(DiscoverResponse.newBuilder().setEntity(held.entity())
                    .build()));
            observer.onCompleted();
        }

        @Override
        public void fetch(FetchRequest request, StreamObserver<FetchResponse> observer) {
            fetches.add(request);
            String nativeId = request.getRef().getNativeId();
            Upstream held = upstream.get(request.getRevisionId().isEmpty() ? nativeId
                    : nativeId + "@" + request.getRevisionId());
            if (held == null) {
                observer.onError(Status.NOT_FOUND.withDescription("gone upstream").asRuntimeException());
                return;
            }
            observer.onNext(frame(FetchFrame.newBuilder().setEntity(held.entity())));
            int chunks = 0;
            for (int from = 0; from < held.bytes().size(); from += chunk) {
                if (held.failAfterChunks() > 0 && chunks == held.failAfterChunks()) {
                    observer.onError(Status.UNAVAILABLE.withDescription("upstream went away").asRuntimeException());
                    return;
                }
                observer.onNext(frame(FetchFrame.newBuilder().setContentChunk(held.bytes()
                        .substring(from, Math.min(held.bytes().size(), from + chunk)))));
                chunks++;
            }
            if (held.completed()) {
                observer.onNext(frame(FetchFrame.newBuilder().setCompleted(FetchCompleted.newBuilder()
                        .setContentBytes(held.bytes().size())
                        .setSha256(held.declaredSha256() == null ? sha256(held.bytes()) : held.declaredSha256()))));
            }
            observer.onCompleted();
        }

        private static FetchResponse frame(FetchFrame.Builder frame) {
            return FetchResponse.newBuilder().setFrame(frame).build();
        }
    }

    /**
     * What a read answered.
     *
     * @param headers the header frames
     * @param bytes the chunks, joined
     * @param failure the status the stream ended with; null when it completed
     */
    private record Read(List<Content> headers, ByteString bytes, StatusRuntimeException failure) {

        Content header() {
            assertThat(headers).hasSize(1);
            return headers.getFirst();
        }

        Status.Code code() {
            return failure == null ? Status.Code.OK : failure.getStatus().getCode();
        }

        ErrorInfo errorInfo() throws Exception {
            for (Any detail : StatusProto.fromThrowable(failure).getDetailsList()) {
                if (detail.is(ErrorInfo.class)) {
                    return detail.unpack(ErrorInfo.class);
                }
            }
            throw new AssertionError("no ErrorInfo on " + failure);
        }
    }

    static String sha256(ByteString bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new AssertionError(e);
        }
    }

    /** Bytes that differ from one position to the next and from one seed to another. */
    static ByteString bytes(int size, int seed) {
        byte[] bytes = new byte[size];
        for (int i = 0; i < size; i++) {
            bytes[i] = (byte) (i * 31 + seed);
        }
        return ByteString.copyFrom(bytes);
    }

    static EntityRef ref(String kind, String nativeId) {
        return EntityRef.newBuilder().setConnectorId("fake").setConnectionId(CoreFixture.CONNECTION).setKind(kind)
                .setNativeId(nativeId).build();
    }

    /** A file the source gives no revision, with its content by reference. */
    private static Entity file(String nativeId, long seconds, ByteString bytes) {
        return Entity.newBuilder().setRef(ref("file", nativeId)).setTitle(nativeId + ".pdf").setObservedAt(READ_AT)
                .setPayload(Any.pack(Timestamp.newBuilder().setSeconds(seconds).build()))
                .setContent(Content.newBuilder().setMediaType("application/pdf").setSizeBytes(bytes.size())
                        .setSha256(sha256(bytes)).setReference("https://files.example/" + nativeId))
                .build();
    }

    /** A page at a revision of the source, with its content by reference. */
    private static Entity page(String nativeId, String revisionId, ByteString bytes) {
        return Entity.newBuilder().setRef(ref("page", nativeId)).setRevisionId(revisionId).setObservedAt(READ_AT)
                .setPayload(Any.pack(Timestamp.newBuilder().setSeconds(1).build()))
                .setContent(Content.newBuilder().setMediaType("text/html").setSizeBytes(bytes.size())
                        .setReference("https://pages.example/" + nativeId))
                .build();
    }

    /** Records changes through an Extract run and waits for the run to complete. */
    private void record(Change... changes) {
        List<ExtractEvent> frames = new ArrayList<>();
        for (Change change : changes) {
            frames.add(ExtractEvent.newBuilder().setChange(change).build());
        }
        frames.add(ExtractEvent.newBuilder().setPassCompleted(PassCompleted.getDefaultInstance()).build());
        connector.extractFrames = frames;
        String runId = core.stub.startExtract(StartExtractRequest.newBuilder()
                .setConnectionId(CoreFixture.CONNECTION).build()).getRun().getRunId();
        List<WatchRunResponse> log = new ArrayList<>();
        core.stub.withDeadlineAfter(10, TimeUnit.SECONDS).watchRun(WatchRunRequest.newBuilder().setRunId(runId)
                .build()).forEachRemaining(log::add);
        assertThat(log.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
    }

    static Change upsert(Entity entity) {
        return Change.newBuilder().setChangeId("c-" + entity.getRef().getNativeId())
                .setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT).setEntity(entity).setOccurredAt(READ_AT)
                .build();
    }

    private static Change delete(EntityRef ref) {
        return Change.newBuilder().setChangeId("d-" + ref.getNativeId())
                .setOperation(ChangeOperation.CHANGE_OPERATION_DELETE).setEntity(Entity.newBuilder().setRef(ref))
                .setOccurredAt(READ_AT).build();
    }

    /** Records an entity and makes it what the source holds. */
    private Asset recorded(Entity entity, ByteString bytes) {
        connector.upstream.put(entity.getRef().getNativeId(), new Upstream(entity, bytes));
        if (!entity.getRevisionId().isEmpty()) {
            connector.upstream.put(entity.getRef().getNativeId() + "@" + entity.getRevisionId(),
                    new Upstream(entity, bytes));
        }
        record(upsert(entity));
        return row(entity.getRef());
    }

    private Asset row(EntityRef ref) {
        return core.ledger.getAsset(GetAssetRequest.newBuilder().setRef(ref).build()).getAsset();
    }

    private static ReadContentRequest.Builder revision(EntityRef ref, String revisionId) {
        return ReadContentRequest.newBuilder().setRevision(EntityRevision.newBuilder().setRef(ref)
                .setRevisionId(revisionId));
    }

    /** The read by the claim check a recorded row carries. */
    private static ReadContentRequest.Builder claimCheck(Asset row) {
        assertThat(row.getContent().hasReference()).isTrue();
        return ReadContentRequest.newBuilder().setReference(row.getContent().getReference());
    }

    private Read read(ReadContentRequest.Builder request) {
        return read(core.stub, request);
    }

    private static Read read(EntityServiceGrpc.EntityServiceBlockingStub stub, ReadContentRequest.Builder request) {
        List<Content> headers = new ArrayList<>();
        ByteString bytes = ByteString.EMPTY;
        Iterator<ReadContentResponse> frames = stub.readContent(request.build());
        try {
            while (frames.hasNext()) {
                ReadContentResponse frame = frames.next();
                if (frame.hasHeader()) {
                    assertThat(bytes).as("the header comes before every chunk").isEmpty();
                    headers.add(frame.getHeader());
                } else {
                    bytes = bytes.concat(frame.getChunk());
                }
            }
        } catch (StatusRuntimeException e) {
            return new Read(headers, bytes, e);
        }
        return new Read(headers, bytes, null);
    }

    @Test
    void theBytesOfTheCurrentRevisionAreStreamedFromTheConnectorsFetch() {
        ByteString bytes = bytes(4500, 1);
        Asset row = recorded(file("F1", 1, bytes), bytes);

        Read read = read(revision(row.getRef(), row.getRevisionId()));

        assertThat(read.failure()).isNull();
        assertThat(read.bytes()).isEqualTo(bytes);
        assertThat(read.header()).isEqualTo(Content.newBuilder().setMediaType("application/pdf")
                .setSizeBytes(4500).setSha256(sha256(bytes)).build());
        assertThat(connector.fetches).singleElement().satisfies(fetch -> {
            assertThat(fetch.getRef()).isEqualTo(row.getRef());
            assertThat(fetch.getIncludeContent()).isTrue();
            assertThat(fetch.getRevisionId()).isEmpty();
            assertThat(fetch.getMaxBytes()).isZero();
            assertThat(fetch.getConnection().getConnectionId()).isEqualTo(CoreFixture.CONNECTION);
            assertThat(fetch.getConnection().getSecrets()).isEqualTo(Any.pack(SECRET));
        });
    }

    @Test
    void aLargeChunkOfTheConnectorIsPassedOnInChunksOfAtMost64KiB() {
        connector.chunk = 300_000;
        ByteString bytes = bytes(700_000, 5);
        Asset row = recorded(file("F1", 1, bytes), bytes);
        ReadContentRequest.Builder request = revision(row.getRef(), row.getRevisionId());
        List<Integer> sizes = new ArrayList<>();
        ByteString read = ByteString.EMPTY;

        Iterator<ReadContentResponse> frames = core.stub.readContent(request.clone().setOffset(10).build());
        while (frames.hasNext()) {
            ReadContentResponse frame = frames.next();
            if (frame.hasChunk()) {
                sizes.add(frame.getChunk().size());
                read = read.concat(frame.getChunk());
            }
        }

        assertThat(read).isEqualTo(bytes.substring(10));
        assertThat(sizes).allMatch(size -> size > 0 && size <= 64 * 1024);
        assertThat(sizes).hasSize(12);
    }

    @Test
    void offsetAndLengthSelectARangeAcrossTheConnectorsChunks() {
        ByteString bytes = bytes(4500, 2);
        Asset row = recorded(file("F1", 1, bytes), bytes);
        ReadContentRequest.Builder request = revision(row.getRef(), row.getRevisionId());

        assertThat(read(request.clone().setOffset(950).setLength(1200)).bytes())
                .isEqualTo(bytes.substring(950, 2150));
        assertThat(read(request.clone().setOffset(3999)).bytes()).isEqualTo(bytes.substring(3999));
        assertThat(read(request.clone().setLength(1000)).bytes()).isEqualTo(bytes.substring(0, 1000));
        assertThat(read(request.clone().setOffset(4000).setLength(9000)).bytes()).isEqualTo(bytes.substring(4000));
        Read atTheEnd = read(request.clone().setOffset(4500));
        assertThat(atTheEnd.failure()).isNull();
        assertThat(atTheEnd.header().getSizeBytes()).isEqualTo(4500);
        assertThat(atTheEnd.bytes()).isEmpty();
        Read pastTheEnd = read(request.clone().setOffset(4501));
        assertThat(pastTheEnd.code()).isEqualTo(Status.Code.OUT_OF_RANGE);
        assertThat(pastTheEnd.bytes()).isEmpty();
        assertThat(read(request.clone().setOffset(-1)).code()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(read(request.clone().setLength(-1)).code()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void aPastRevisionOfAKindThatCannotFetchOneIsUnavailable() throws Exception {
        ByteString first = bytes(2000, 3);
        Asset old = recorded(file("F1", 1, first), first);
        ByteString second = bytes(2000, 4);
        Asset current = recorded(file("F1", 2, second), second);
        connector.fetches.clear();

        Read read = read(revision(old.getRef(), old.getRevisionId()));

        assertThat(current.getRevisionId()).isNotEqualTo(old.getRevisionId());
        assertThat(read.code()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(read.errorInfo().getReason()).isEqualTo("CONTENT_UNAVAILABLE");
        assertThat(read.errorInfo().getDomain()).isEqualTo("integration.pipestream.ai");
        assertThat(read.errorInfo().getMetadataMap()).containsEntry("current_revision_id", current.getRevisionId());
        assertThat(read.headers()).isEmpty();
        assertThat(read.bytes()).isEmpty();
        assertThat(connector.fetches).isEmpty();
    }

    @Test
    void aKindThatFetchesRevisionsServesAPastOneAndTheCurrentOneById() {
        ByteString first = bytes(1500, 5);
        recorded(page("P1", "v1", first), first);
        ByteString second = bytes(2500, 6);
        Asset current = recorded(page("P1", "v2", second), second);
        connector.fetches.clear();

        Read past = read(revision(current.getRef(), "v1"));
        Read latest = read(revision(current.getRef(), "v2"));

        assertThat(current.getRevisionId()).isEqualTo("v2");
        assertThat(past.bytes()).isEqualTo(first);
        assertThat(past.header().getSizeBytes()).isEqualTo(1500);
        assertThat(latest.bytes()).isEqualTo(second);
        assertThat(connector.fetches).extracting(FetchRequest::getRevisionId).containsExactly("v1", "v2");
        assertThat(read(revision(current.getRef(), "v0")).code()).isEqualTo(Status.Code.NOT_FOUND);
    }

    @Test
    void aConnectorThatAnswersAnotherRevisionThanTheOneAskedIsNotServed() throws Exception {
        ByteString first = bytes(1500, 7);
        Asset row = recorded(page("P1", "v1", first), first);
        connector.upstream.put("P1@v1", new Upstream(page("P1", "v9", first), first));

        Read read = read(revision(row.getRef(), "v1"));

        assertThat(read.code()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(read.errorInfo().getReason()).isEqualTo("CONTENT_UNAVAILABLE");
        assertThat(read.errorInfo().getMetadataMap()).containsEntry("current_revision_id", "v9");
        assertThat(read.headers()).isEmpty();
        assertThat(read.bytes()).isEmpty();
    }

    @Test
    void bytesOfARevisionTheSourceHasMovedOnFromAreNotServedAsTheRecordedOne() throws Exception {
        ByteString recordedBytes = bytes(2000, 8);
        Asset row = recorded(file("F1", 1, recordedBytes), recordedBytes);
        ByteString changed = bytes(2000, 9);
        connector.upstream.put("F1", new Upstream(file("F1", 2, changed), changed));

        Read read = read(revision(row.getRef(), row.getRevisionId()));

        assertThat(read.code()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(read.errorInfo().getReason()).isEqualTo("CONTENT_UNAVAILABLE");
        assertThat(read.errorInfo().getMetadataMap().get("current_revision_id")).isNotEmpty()
                .isNotEqualTo(row.getRevisionId());
        assertThat(read.headers()).isEmpty();
        assertThat(read.bytes()).isEmpty();
        assertThat(row(row.getRef()).getRevisionId()).isEqualTo(row.getRevisionId());
    }

    @Test
    void aNewRevisionWithTheSameContentRevisionStillServesTheBytes() {
        ByteString bytes = bytes(2000, 10);
        Entity recordedEntity = file("F1", 1, bytes).toBuilder().setContentRevisionId("ctag-1").build();
        Asset row = recorded(recordedEntity, bytes);
        connector.upstream.put("F1", new Upstream(recordedEntity.toBuilder().setTitle("renamed.pdf").build(), bytes));

        Read read = read(revision(row.getRef(), row.getRevisionId()));

        assertThat(read.failure()).isNull();
        assertThat(read.bytes()).isEqualTo(bytes);
    }

    /** A file with a content revision of the source and no digest. */
    private static Entity tagged(long seconds, String contentRevisionId, ByteString bytes) {
        Entity file = file("F1", seconds, bytes);
        return file.toBuilder().setContentRevisionId(contentRevisionId)
                .setContent(file.getContent().toBuilder().clearSha256()).build();
    }

    @Test
    void aPastRevisionRecordedWithTheContentRevisionOfTheCurrentOneIsReadAsTheCurrentOne() throws Exception {
        ByteString bytes = bytes(2000, 30);
        Asset old = recorded(tagged(1, "ctag-1", bytes), bytes);
        Asset current = recorded(tagged(2, "ctag-1", bytes), bytes);
        connector.fetches.clear();

        Read byRevision = read(revision(old.getRef(), old.getRevisionId()));
        Read byClaimCheck = read(claimCheck(old).setOffset(500).setLength(1000));

        assertThat(current.getRevisionId()).isNotEqualTo(old.getRevisionId());
        assertThat(byRevision.failure()).isNull();
        assertThat(byRevision.bytes()).isEqualTo(bytes);
        assertThat(byRevision.header()).isEqualTo(Content.newBuilder().setMediaType("application/pdf")
                .setSizeBytes(2000).build());
        assertThat(byClaimCheck.bytes()).isEqualTo(bytes.substring(500, 1500));
        assertThat(connector.fetches).extracting(FetchRequest::getRevisionId).containsExactly("", "");

        ByteString changed = bytes(2000, 31);
        Asset next = recorded(tagged(3, "ctag-2", changed), changed);
        connector.fetches.clear();
        Read afterAChange = read(claimCheck(old));
        assertThat(afterAChange.code()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(afterAChange.errorInfo().getReason()).isEqualTo("CONTENT_UNAVAILABLE");
        assertThat(afterAChange.errorInfo().getMetadataMap()).containsEntry("current_revision_id",
                next.getRevisionId());
        assertThat(read(claimCheck(current)).code()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(connector.fetches).isEmpty();
    }

    @Test
    void aPastRevisionRecordedWithTheDigestOfTheCurrentOneIsReadAsTheCurrentOne() throws Exception {
        ByteString bytes = bytes(2000, 32);
        Asset old = recorded(file("F1", 1, bytes), bytes);
        Asset current = recorded(file("F1", 2, bytes), bytes);

        Read read = read(claimCheck(old));

        assertThat(current.getRevisionId()).isNotEqualTo(old.getRevisionId());
        assertThat(read.failure()).isNull();
        assertThat(read.bytes()).isEqualTo(bytes);

        record(delete(old.getRef()));
        connector.fetches.clear();
        Read deleted = read(claimCheck(old));
        assertThat(deleted.code()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(deleted.errorInfo().getReason()).isEqualTo("CONTENT_UNAVAILABLE");
        assertThat(connector.fetches).isEmpty();
    }

    @Test
    void inlineContentIsServedFromThePayloadStoreWithoutTheConnector() {
        ByteString bytes = bytes(150_000, 11);
        Entity inline = Entity.newBuilder().setRef(ref("file", "F1")).setObservedAt(READ_AT)
                .setPayload(Any.pack(Timestamp.newBuilder().setSeconds(1).build()))
                .setContent(Content.newBuilder().setMediaType("text/plain").setInline(bytes)).build();
        record(upsert(inline));
        Asset row = row(inline.getRef());

        Read whole = read(revision(row.getRef(), row.getRevisionId()));
        Read range = read(revision(row.getRef(), row.getRevisionId()).setOffset(70_000).setLength(70_000));

        assertThat(whole.failure()).isNull();
        assertThat(whole.bytes()).isEqualTo(bytes);
        assertThat(whole.header()).isEqualTo(Content.newBuilder().setMediaType("text/plain").setSizeBytes(150_000)
                .build());
        assertThat(range.bytes()).isEqualTo(bytes.substring(70_000, 140_000));
        assertThat(read(revision(row.getRef(), row.getRevisionId()).setOffset(150_000)).bytes()).isEmpty();
        assertThat(read(revision(row.getRef(), row.getRevisionId()).setOffset(150_001)).code())
                .isEqualTo(Status.Code.OUT_OF_RANGE);
        assertThat(connector.fetches).isEmpty();
    }

    @Test
    void anEntityOrConnectionTheCoreDoesNotHoldIsNotFound() {
        assertThat(read(revision(ref("file", "nope"), "r1")).code()).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(read(revision(ref("file", "F1").toBuilder().setConnectionId("conn-9").build(), "r1")).code())
                .isEqualTo(Status.Code.NOT_FOUND);
        assertThat(connector.fetches).isEmpty();
    }

    @Test
    void aRequestThatNamesNoRevisionOrAnotherConnectorsEntityIsInvalid() {
        assertThat(read(ReadContentRequest.newBuilder()).code()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(read(revision(ref("file", "F1"), "")).code()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(read(revision(ref("file", ""), "r1")).code()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(read(revision(ref("file", "F1").toBuilder().setConnectorId("other").build(), "r1")).code())
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void aClaimCheckIsReadAsTheRevisionItNames() {
        ByteString bytes = bytes(4500, 12);
        Asset row = recorded(file("F1", 1, bytes), bytes);

        Read read = read(claimCheck(row));

        assertThat(read.failure()).isNull();
        assertThat(read.bytes()).isEqualTo(bytes);
        assertThat(read.header()).isEqualTo(read(revision(row.getRef(), row.getRevisionId())).header())
                .isEqualTo(Content.newBuilder().setMediaType("application/pdf").setSizeBytes(4500)
                        .setSha256(sha256(bytes)).build());
        assertThat(connector.fetches).hasSize(2);
        assertThat(connector.fetches.get(0)).isEqualTo(connector.fetches.get(1));
        assertThat(read(claimCheck(row).setOffset(950).setLength(1200)).bytes())
                .isEqualTo(bytes.substring(950, 2150));
        assertThat(read(claimCheck(row).setOffset(3999)).bytes()).isEqualTo(bytes.substring(3999));
        assertThat(read(claimCheck(row).setOffset(4501)).code()).isEqualTo(Status.Code.OUT_OF_RANGE);
        assertThat(read(claimCheck(row).setOffset(-1)).code()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void aClaimCheckOfAPastRevisionIsServedOnlyForAKindThatFetchesOne() throws Exception {
        ByteString first = bytes(1500, 20);
        Asset oldFile = recorded(file("F1", 1, first), first);
        Asset oldPage = recorded(page("P1", "v1", first), first);
        ByteString second = bytes(1500, 21);
        Asset file = recorded(file("F1", 2, second), second);
        Asset page = recorded(page("P1", "v2", second), second);
        connector.fetches.clear();

        Read refused = read(claimCheck(oldFile));
        assertThat(refused.code()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(refused.errorInfo().getReason()).isEqualTo("CONTENT_UNAVAILABLE");
        assertThat(refused.errorInfo().getMetadataMap()).containsEntry("current_revision_id", file.getRevisionId());
        assertThat(refused.headers()).isEmpty();
        assertThat(connector.fetches).isEmpty();
        assertThat(read(claimCheck(oldPage)).bytes()).isEqualTo(first);
        assertThat(read(claimCheck(page)).bytes()).isEqualTo(second);
        assertThat(connector.fetches).extracting(FetchRequest::getRevisionId).containsExactly("v1", "v2");
    }

    @Test
    void aClaimCheckIsUnavailableOnceTheSourceMovedOnOrTheEntityIsDeleted() throws Exception {
        ByteString bytes = bytes(2000, 22);
        Asset row = recorded(file("F1", 1, bytes), bytes);
        ByteString changed = bytes(2000, 23);
        connector.upstream.put("F1", new Upstream(file("F1", 2, changed), changed));

        Read moved = read(claimCheck(row));
        assertThat(moved.code()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(moved.errorInfo().getReason()).isEqualTo("CONTENT_UNAVAILABLE");
        assertThat(moved.headers()).isEmpty();
        assertThat(moved.bytes()).isEmpty();

        record(delete(row.getRef()));
        connector.fetches.clear();
        Read deleted = read(claimCheck(row));
        assertThat(deleted.code()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(deleted.errorInfo().getReason()).isEqualTo("CONTENT_UNAVAILABLE");
        assertThat(connector.fetches).isEmpty();
    }

    @Test
    void bytesThatAreNotTheDeclaredOnesEndAReadByClaimCheckWithDataLoss() {
        ByteString bytes = bytes(2500, 24);
        Asset row = recorded(file("F1", 1, bytes), bytes);
        connector.upstream.put("F1", new Upstream(file("F1", 1, bytes), bytes.substring(0, 2400)));

        assertThat(read(claimCheck(row)).code()).isEqualTo(Status.Code.DATA_LOSS);
    }

    @Test
    void aReferenceThatIsNoClaimCheckOfTheCoreIsInvalid() {
        ByteString bytes = bytes(100, 25);
        Asset row = recorded(file("F1", 1, bytes), bytes);
        String claimCheck = row.getContent().getReference();
        connector.fetches.clear();

        for (String reference : List.of("", "https://files.example/F1?tempauth=s3cr3t", "s3cr3t",
                claimCheck.substring(0, claimCheck.length() - 1), claimCheck.substring(0, claimCheck.length() / 2),
                claimCheck + "A", claimCheck + "=", "cc2." + claimCheck.substring(4), claimCheck.substring(4),
                "cc1.B" + claimCheck.substring(5))) {
            Read read = read(ReadContentRequest.newBuilder().setReference(reference));

            assertThat(read.code()).as(reference).isEqualTo(Status.Code.INVALID_ARGUMENT);
            assertThat(read.failure()).hasMessageContaining("reference").message().doesNotContain("s3cr3t");
            assertThat(read.headers()).isEmpty();
        }
        assertThat(connector.fetches).isEmpty();
    }

    @Test
    void aClaimCheckForSomethingElseIsAnsweredLikeAReadOfThatRevision() throws Exception {
        ByteString bytes = bytes(100, 26);
        Asset row = recorded(file("F1", 1, bytes), bytes);
        connector.fetches.clear();

        Read otherRevision = read(ReadContentRequest.newBuilder()
                .setReference(ClaimChecks.mint(row.getRef(), "f".repeat(64))));
        assertThat(otherRevision.code()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(otherRevision.errorInfo().getReason()).isEqualTo("CONTENT_UNAVAILABLE");
        assertThat(read(ReadContentRequest.newBuilder().setReference(ClaimChecks.mint(ref("file", "nope"), "r1")))
                .code()).isEqualTo(Status.Code.NOT_FOUND);
        Read otherConnector = read(ReadContentRequest.newBuilder().setReference(ClaimChecks.mint(
                row.getRef().toBuilder().setConnectorId("other").build(), row.getRevisionId())));
        assertThat(otherConnector.code()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(otherConnector.failure()).hasMessageContaining("reference.connector_id");
        assertThat(connector.fetches).isEmpty();
    }

    @Test
    void aConnectorFailureInTheMiddleOfTheStreamEndsTheReadWithThatStatus() {
        ByteString bytes = bytes(4500, 13);
        Asset row = recorded(file("F1", 1, bytes), bytes);
        connector.upstream.put("F1", new Upstream(file("F1", 1, bytes), bytes, 2, true, null));

        Read read = read(revision(row.getRef(), row.getRevisionId()));

        assertThat(read.code()).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(read.failure()).hasMessageContaining("upstream went away");
        assertThat(read.bytes()).isEqualTo(bytes.substring(0, 2 * CHUNK));
    }

    @Test
    void anEntityTheSourceNoLongerHoldsEndsTheReadWithTheConnectorsStatus() {
        ByteString bytes = bytes(100, 14);
        Asset row = recorded(file("F1", 1, bytes), bytes);
        connector.upstream.clear();

        Read read = read(revision(row.getRef(), row.getRevisionId()));

        assertThat(read.code()).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(read.failure()).hasMessageContaining("gone upstream");
        assertThat(read.headers()).isEmpty();
    }

    @Test
    void bytesThatAreNotTheOnesTheConnectorDeclaredEndTheReadWithDataLoss() {
        ByteString bytes = bytes(2500, 15);
        Asset row = recorded(file("F1", 1, bytes), bytes);
        ReadContentRequest.Builder request = revision(row.getRef(), row.getRevisionId());

        connector.upstream.put("F1", new Upstream(file("F1", 1, bytes), bytes, 0, true, "ab".repeat(32)));
        assertThat(read(request).code()).isEqualTo(Status.Code.DATA_LOSS);

        connector.upstream.put("F1", new Upstream(file("F1", 1, bytes), bytes, 0, false, null));
        Read cutShort = read(request);
        assertThat(cutShort.code()).isEqualTo(Status.Code.DATA_LOSS);
        assertThat(cutShort.failure()).hasMessageContaining("completed frame");

        connector.upstream.put("F1", new Upstream(file("F1", 1, bytes), bytes.substring(0, 2400)));
        Read otherBytes = read(request);
        assertThat(otherBytes.code()).isEqualTo(Status.Code.DATA_LOSS);
        assertThat(otherBytes.failure()).hasMessageContaining(sha256(bytes));

        assertThat(read(request.clone().setLength(1000)).failure()).isNull();
    }

    @Test
    void theRevisionOfADeletedEntityIsUnavailable() throws Exception {
        ByteString bytes = bytes(100, 16);
        Asset row = recorded(file("F1", 1, bytes), bytes);
        record(delete(row.getRef()));
        connector.fetches.clear();

        Read read = read(revision(row.getRef(), row.getRevisionId()));

        assertThat(read.code()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(read.errorInfo().getReason()).isEqualTo("CONTENT_UNAVAILABLE");
        assertThat(read.errorInfo().getMetadataMap()).doesNotContainKey("current_revision_id");
        assertThat(connector.fetches).isEmpty();
    }

    @Test
    void aDerivedEntityHasOnlyTheContentRecordedInline() throws Exception {
        EntityRef derived = ref("chunk", "F1#0");
        core.ledgerWrite.recordAsset(RecordAssetRequest.newBuilder().setAsset(Asset.newBuilder().setRef(derived)
                .setRevisionId("d1").setFingerprint("f1").setObservedAt(READ_AT)
                .setContent(Content.newBuilder().setReference("elsewhere"))
                .setLineage(Lineage.newBuilder().addDerivedFrom(EntityRevision.newBuilder()
                        .setRef(ref("file", "F1")).setRevisionId("r1")).setProducerId("parser"))).build());

        Read read = read(revision(derived, "d1"));

        assertThat(read.code()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(read.errorInfo().getReason()).isEqualTo("CONTENT_UNAVAILABLE");
        assertThat(connector.fetches).isEmpty();

        ByteString bytes = bytes(300, 17);
        core.payloads.put(row(derived).getAssetId(), Entity.newBuilder().setRef(derived).setRevisionId("d1")
                .setContent(Content.newBuilder().setInline(bytes)).build());
        assertThat(read(revision(derived, "d1")).bytes()).isEqualTo(bytes);
    }

    @Test
    void aHookReadsContentWithItsChainToken() {
        ByteString bytes = bytes(1200, 18);
        Asset row = recorded(file("F1", 1, bytes), bytes);
        Metadata chain = new Metadata();
        chain.put(HookChain.HEADER, "token-1");

        Read read = read(core.stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(chain)),
                revision(row.getRef(), row.getRevisionId()));

        assertThat(read.failure()).isNull();
        assertThat(read.bytes()).isEqualTo(bytes);
        assertThat(read(core.stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(chain)),
                claimCheck(row)).bytes()).isEqualTo(bytes);
    }
}
