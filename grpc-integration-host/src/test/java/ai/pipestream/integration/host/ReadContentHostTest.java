package ai.pipestream.integration.host;

import ai.pipestream.server.GrpcTransport;
import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ActionSupport;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.CatalogServiceGrpc;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.Content;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.DescribeResponse;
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
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.ReadContentRequest;
import ai.pipestream.integration.v1.ReadContentResponse;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import ai.pipestream.server.FlowControlInterceptor;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import io.grpc.stub.StreamObserver;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * ReadContent through the core process over real ports: a connector streams a file far larger
 * than any buffer on the way, and the reader's pace decides how much of it the connector sends.
 */
class ReadContentHostTest {

    private static final GrpcTransport TRANSPORT = GrpcTransport.from(
            Map.of(GrpcTransport.ENV_SECURITY, "plaintext"));

    private static final FileDescriptorSet TYPES = FileDescriptorSet.newBuilder()
            .addFile(Duration.getDescriptor().getFile().toProto())
            .addFile(Timestamp.getDescriptor().getFile().toProto()).build();
    private static final Timestamp READ_AT = Timestamp.newBuilder().setSeconds(1_800_000_000L).build();
    /** What every locator of the connector holds. */
    private static final String TOKEN = "eyJhbGciOiJ-s3cr3t-";
    private static final int CHUNK_BYTES = 64 * 1024;
    private static final int CHUNKS = 2048;
    private static final long TOTAL_BYTES = (long) CHUNK_BYTES * CHUNKS;
    private static final EntityRef FILE = EntityRef.newBuilder().setConnectorId("fake").setConnectionId("conn-1")
            .setKind("file").setNativeId("F1").build();

    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final StreamingConnector connector = new StreamingConnector();
    private Server source;
    private IntegrationHost host;
    private ManagedChannel channel;
    private String revisionId;
    private String claimCheck;
    private List<WatchRunResponse> log;

    @BeforeEach
    void start() throws Exception {
        source = TRANSPORT.server(0).executor(executor)
                .addService(ServerInterceptors.intercept(connector, new FlowControlInterceptor())).build().start();
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        host = IntegrationHost.start(HostSettings.from(Map.of(HostSettings.ENV_GRPC_PORT, "0",
                GrpcTransport.ENV_SECURITY, "plaintext",
                HostSettings.ENV_SECRET_KEY, Base64.getEncoder().encodeToString(key))));
        channel = TRANSPORT.channel("localhost:" + host.port()).build();
        CatalogServiceGrpc.CatalogServiceBlockingStub catalog = CatalogServiceGrpc.newBlockingStub(channel);
        catalog.registerConnector(RegisterConnectorRequest.newBuilder()
                .setEndpoint("localhost:" + source.getPort()).build());
        catalog.createConnection(CreateConnectionRequest.newBuilder().setConnection(Connection.newBuilder()
                .setConnectionId("conn-1").setConnectorId("fake").setDisplayName("Fake one")
                .setSettings(Any.pack(Duration.newBuilder().setSeconds(30).build()))
                .setSecrets(Any.pack(Timestamp.newBuilder().setSeconds(42).build()))).build());
        EntityServiceGrpc.EntityServiceBlockingStub entities = EntityServiceGrpc.newBlockingStub(channel);
        String runId = entities.startExtract(StartExtractRequest.newBuilder().setConnectionId("conn-1").build())
                .getRun().getRunId();
        log = new ArrayList<>();
        entities.withDeadlineAfter(30, TimeUnit.SECONDS).watchRun(WatchRunRequest.newBuilder().setRunId(runId)
                .build()).forEachRemaining(log::add);
        assertThat(log.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        Asset row = row();
        revisionId = row.getRevisionId();
        claimCheck = row.getContent().getReference();
    }

    @AfterEach
    void stop() throws Exception {
        channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        host.close();
        source.shutdownNow().awaitTermination();
        executor.shutdownNow();
    }

    private Asset row() {
        return LedgerServiceGrpc.newBlockingStub(channel).getAsset(GetAssetRequest.newBuilder().setRef(FILE).build())
                .getAsset();
    }

    /** The file as the source describes it: no revision of its own, content by a locator that differs on every read. */
    private static Entity file(long version) {
        return Entity.newBuilder().setRef(FILE).setTitle("big.bin").setObservedAt(READ_AT)
                .setPayload(Any.pack(Timestamp.newBuilder().setSeconds(version).build()))
                .setContent(Content.newBuilder().setMediaType("application/octet-stream").setSizeBytes(TOTAL_BYTES)
                        .setReference("https://files.example/F1?tempauth=" + TOKEN + UUID.randomUUID()))
                .build();
    }

    /** The bytes of one chunk of the file; every chunk differs. */
    private static ByteString chunk(int index) {
        byte[] bytes = new byte[CHUNK_BYTES];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) (i * 7 + index * 13);
        }
        return ByteString.copyFrom(bytes);
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new AssertionError(e);
        }
    }

    private static String expectedSha256() {
        MessageDigest digest = sha256();
        for (int index = 0; index < CHUNKS; index++) {
            digest.update(chunk(index).asReadOnlyByteBuffer());
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    /** Extract emits the file; Fetch streams it chunk by chunk, each sent only once the transport takes it. */
    private static final class StreamingConnector extends ConnectorServiceGrpc.ConnectorServiceImplBase {

        final AtomicLong chunksSent = new AtomicLong();
        final CountDownLatch cancelled = new CountDownLatch(1);
        volatile long version = 1;

        @Override
        public void describe(DescribeRequest request, StreamObserver<DescribeResponse> observer) {
            observer.onNext(DescribeResponse.newBuilder().setConnector(ConnectorDescriptor.newBuilder()
                    .setConnectorId("fake").setDisplayName("Fake").setVersion("1")
                    .setSettingsType("google.protobuf.Duration").setSecretsType("google.protobuf.Timestamp")
                    .setTypes(TYPES)
                    .addKinds(EntityKind.newBuilder().setKind("file").setPayloadType("google.protobuf.Timestamp")
                            .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_EXTRACT))
                            .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_FETCH))))
                    .build());
            observer.onCompleted();
        }

        @Override
        public void extract(ExtractRequest request, StreamObserver<ExtractResponse> observer) {
            observer.onNext(ExtractResponse.newBuilder().setEvent(ExtractEvent.newBuilder().setChange(Change
                    .newBuilder().setChangeId("c1").setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT)
                    .setEntity(file(version)).setOccurredAt(READ_AT))).build());
            observer.onNext(ExtractResponse.newBuilder().setEvent(ExtractEvent.newBuilder()
                    .setPassCompleted(PassCompleted.getDefaultInstance())).build());
            observer.onCompleted();
        }

        @Override
        public void fetch(FetchRequest request, StreamObserver<FetchResponse> observer) {
            MessageDigest digest = sha256();
            try {
                observer.onNext(frame(FetchFrame.newBuilder().setEntity(file(version))));
                for (int index = 0; index < CHUNKS; index++) {
                    ByteString bytes = chunk(index);
                    digest.update(bytes.asReadOnlyByteBuffer());
                    observer.onNext(frame(FetchFrame.newBuilder().setContentChunk(bytes)));
                    chunksSent.incrementAndGet();
                }
                observer.onNext(frame(FetchFrame.newBuilder().setCompleted(FetchCompleted.newBuilder()
                        .setContentBytes(TOTAL_BYTES).setSha256(HexFormat.of().formatHex(digest.digest())))));
                observer.onCompleted();
            } catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() == Status.Code.CANCELLED) {
                    cancelled.countDown();
                }
            }
        }

        private static FetchResponse frame(FetchFrame.Builder frame) {
            return FetchResponse.newBuilder().setFrame(frame).build();
        }
    }

    /** A reader that takes one frame at a time, and only while it is not paused. */
    private static final class Reader implements ClientResponseObserver<ReadContentRequest, ReadContentResponse> {

        final CompletableFuture<Void> done = new CompletableFuture<>();
        final CountDownLatch firstChunk = new CountDownLatch(1);
        final MessageDigest digest = sha256();
        final AtomicLong bytes = new AtomicLong();
        final List<Content> headers = new ArrayList<>();
        private final boolean pauseAfterFirstChunk;
        private ClientCallStreamObserver<ReadContentRequest> call;

        Reader(boolean pauseAfterFirstChunk) {
            this.pauseAfterFirstChunk = pauseAfterFirstChunk;
        }

        @Override
        public void beforeStart(ClientCallStreamObserver<ReadContentRequest> requests) {
            call = requests;
            requests.disableAutoRequestWithInitial(1);
        }

        @Override
        public void onNext(ReadContentResponse frame) {
            if (frame.hasHeader()) {
                headers.add(frame.getHeader());
                call.request(1);
                return;
            }
            digest.update(frame.getChunk().asReadOnlyByteBuffer());
            boolean first = bytes.getAndAdd(frame.getChunk().size()) == 0;
            if (first) {
                firstChunk.countDown();
            }
            if (!(first && pauseAfterFirstChunk)) {
                call.request(1);
            }
        }

        @Override
        public void onError(Throwable failure) {
            done.completeExceptionally(failure);
        }

        @Override
        public void onCompleted() {
            done.complete(null);
        }

        void resume() {
            call.request(1);
        }

        void cancel() {
            call.cancel("the reader stopped", null);
        }
    }

    private Reader open(boolean pauseAfterFirstChunk) {
        Reader reader = new Reader(pauseAfterFirstChunk);
        EntityServiceGrpc.newStub(channel).readContent(ReadContentRequest.newBuilder()
                .setRevision(EntityRevision.newBuilder().setRef(FILE).setRevisionId(revisionId)).build(), reader);
        return reader;
    }

    private Reader open(ReadContentRequest.Builder request) {
        Reader reader = new Reader(false);
        EntityServiceGrpc.newStub(channel).readContent(request.build(), reader);
        return reader;
    }

    private static void failsWith(Reader reader, Status.Code code) {
        assertThat(reader.done).failsWithin(30, TimeUnit.SECONDS).withThrowableOfType(ExecutionException.class)
                .havingCause().isInstanceOfSatisfying(StatusRuntimeException.class, e ->
                        assertThat(e.getStatus().getCode()).isEqualTo(code));
        assertThat(reader.headers).isEmpty();
        assertThat(reader.bytes.get()).isZero();
    }

    /** Waits until the connector has sent no chunk for a second, and answers how many it sent. */
    private long chunksSentOnceTheConnectorStalls() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        long sent = connector.chunksSent.get();
        int unchanged = 0;
        while (unchanged < 10) {
            assertThat(System.nanoTime()).as("the connector never stopped sending").isLessThan(deadline);
            TimeUnit.MILLISECONDS.sleep(100);
            long now = connector.chunksSent.get();
            unchanged = now == sent ? unchanged + 1 : 0;
            sent = now;
        }
        return sent;
    }

    @Test
    void aLargeFileIsStreamedWholeFromTheConnectorToTheReader() throws Exception {
        Reader reader = open(false);

        reader.done.get(120, TimeUnit.SECONDS);

        assertThat(reader.headers).containsExactly(Content.newBuilder().setMediaType("application/octet-stream")
                .setSizeBytes(TOTAL_BYTES).build());
        assertThat(reader.bytes.get()).isEqualTo(TOTAL_BYTES);
        assertThat(HexFormat.of().formatHex(reader.digest.digest())).isEqualTo(expectedSha256());
    }

    @Test
    void theFileIsReadByTheClaimCheckTheCoreRecordedInPlaceOfTheLocator() throws Exception {
        assertThat(claimCheck).isNotEmpty();
        assertThat(row().toByteString().toStringUtf8()).doesNotContain(TOKEN);
        assertThat(log).allSatisfy(frame -> assertThat(frame.toByteString().toStringUtf8()).doesNotContain(TOKEN));

        Reader whole = open(ReadContentRequest.newBuilder().setReference(claimCheck));
        whole.done.get(120, TimeUnit.SECONDS);
        assertThat(whole.bytes.get()).isEqualTo(TOTAL_BYTES);
        assertThat(HexFormat.of().formatHex(whole.digest.digest())).isEqualTo(expectedSha256());

        Reader range = open(ReadContentRequest.newBuilder().setReference(claimCheck).setOffset(CHUNK_BYTES + 17L)
                .setLength(CHUNK_BYTES));
        range.done.get(30, TimeUnit.SECONDS);
        assertThat(range.headers).containsExactly(Content.newBuilder().setMediaType("application/octet-stream")
                .setSizeBytes(TOTAL_BYTES).build());
        assertThat(range.digest.digest()).isEqualTo(sha256().digest(chunk(1).concat(chunk(2))
                .substring(17, CHUNK_BYTES + 17).toByteArray()));
    }

    @Test
    void aClaimCheckOfBytesTheSourceNoLongerHoldsOrOfNothingIsRefused() {
        connector.version = 2;
        failsWith(open(ReadContentRequest.newBuilder().setReference(claimCheck)), Status.Code.FAILED_PRECONDITION);

        connector.version = 1;
        failsWith(open(ReadContentRequest.newBuilder().setReference(claimCheck.substring(1))),
                Status.Code.INVALID_ARGUMENT);
        failsWith(open(ReadContentRequest.newBuilder().setReference(file(1).getContent().getReference())),
                Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void theConnectorSendsNoFasterThanTheReaderReads() throws Exception {
        Reader reader = open(true);
        assertThat(reader.firstChunk.await(30, TimeUnit.SECONDS)).isTrue();

        long sentWhileThePausedReaderHoldsOneChunk = chunksSentOnceTheConnectorStalls();

        assertThat(sentWhileThePausedReaderHoldsOneChunk).isLessThan(CHUNKS / 4);
        assertThat(reader.done).isNotDone();
        reader.resume();
        reader.done.get(120, TimeUnit.SECONDS);
        assertThat(connector.chunksSent.get()).isEqualTo(CHUNKS);
        assertThat(reader.bytes.get()).isEqualTo(TOTAL_BYTES);
        assertThat(HexFormat.of().formatHex(reader.digest.digest())).isEqualTo(expectedSha256());
    }

    @Test
    void aReaderThatCancelsEndsTheConnectorsStream() throws Exception {
        Reader reader = open(true);
        assertThat(reader.firstChunk.await(30, TimeUnit.SECONDS)).isTrue();

        reader.cancel();

        assertThat(connector.cancelled.await(30, TimeUnit.SECONDS)).isTrue();
        assertThat(connector.chunksSent.get()).isLessThan(CHUNKS);
    }
}
