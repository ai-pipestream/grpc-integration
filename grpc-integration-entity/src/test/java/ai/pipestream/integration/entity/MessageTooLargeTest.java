package ai.pipestream.integration.entity;

import static ai.pipestream.integration.entity.WritingConnector.page;
import static ai.pipestream.integration.entity.WritingConnector.ref;
import static ai.pipestream.integration.entity.WritingConnector.upsert;
import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Content;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.GetRunRequest;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.PutSinkBindingRequest;
import ai.pipestream.integration.v1.ReadContentRequest;
import ai.pipestream.integration.v1.ReadContentResponse;
import ai.pipestream.integration.v1.RegisterSinkRequest;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.SinkDelivery;
import ai.pipestream.integration.v1.StartWatchRequest;
import ai.pipestream.integration.v1.WatchOpen;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.server.GrpcTransport;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import io.grpc.Server;
import io.grpc.Status;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Messages over a receiver's limit between the core, a connector and a sink on real ports. */
class MessageTooLargeTest {

    private static final int MIB = 1024 * 1024;
    private static final GrpcTransport UNLIMITED = GrpcTransport.from(
            Map.of(GrpcTransport.ENV_SECURITY, "plaintext"));
    private static final GrpcTransport ONE_MIB = GrpcTransport.from(Map.of(GrpcTransport.ENV_SECURITY, "plaintext",
            GrpcTransport.ENV_MAX_MESSAGE_BYTES, Integer.toString(MIB)));

    private final WritingConnector connector = new WritingConnector();
    private final SinkDeliveryTest.FakeSink sink = new SinkDeliveryTest.FakeSink();
    private CoreFixture core;
    private Server sinkServer;

    @AfterEach
    void stop() {
        core.close();
        if (sinkServer != null) {
            sinkServer.shutdownNow();
        }
    }

    /** A page whose envelope alone is larger than a 1 MiB limit accepts. */
    private static Entity large(String nativeId) {
        return page(nativeId, "r1", 5).toBuilder().setTitle("t".repeat(2 * MIB)).build();
    }

    /** Binds the fake sink, on a port, to the connection. */
    private void bind(GrpcTransport sinkTransport) throws Exception {
        sinkServer = sinkTransport.server(0).addService(sink).build().start();
        core.catalog.registerSink(RegisterSinkRequest.newBuilder()
                .setEndpoint("localhost:" + sinkServer.getPort()).build());
        core.catalog.putSinkBinding(PutSinkBindingRequest.newBuilder().setBinding(SinkBinding.newBuilder()
                .setBindingId("b1").setSinkId("fake-sink").setConnectionId(CoreFixture.CONNECTION)
                .setSettings(Any.pack(Duration.getDefaultInstance()))
                .setSecrets(Any.pack(Timestamp.getDefaultInstance()))).build());
    }

    private void record(Entity entity) {
        new EntityRecorder(core.catalog, core.ledgerWrite, core.payloads).record(new EntityRecorder.Source(
                core.catalog.listConnectors().getConnectors(0), CoreFixture.CONNECTION, "run-1",
                Any.getDefaultInstance()), upsert(entity.getRef().getNativeId(), entity));
    }

    private Asset row(String nativeId) {
        return core.ledger.getAsset(GetAssetRequest.newBuilder().setRef(ref("page", nativeId)).build()).getAsset();
    }

    private void assertFailed(String nativeId, String message) {
        Asset row = row(nativeId);
        assertThat(row.getDeliveriesList()).singleElement().satisfies(entry -> {
            assertThat(entry.getFailedRowVersion()).isEqualTo(row.getRowVersion());
            assertThat(entry.getDeliveredRowVersion()).isZero();
            assertThat(entry.getErrorMessage()).startsWith(message);
        });
    }

    private void assertDelivered(String nativeId) {
        Asset row = row(nativeId);
        assertThat(row.getDeliveriesList()).extracting(SinkDelivery::getDeliveredRowVersion)
                .containsExactly(row.getRowVersion());
    }

    private List<String> received() {
        return sink.received.stream().map(DeliverRequest::getChange)
                .map(change -> change.getEntity().getRef().getNativeId()).toList();
    }

    @Test
    void aWatchFrameLargerThanTheCoreAcceptsFailsTheRunAndTheStreamIsNotOpenedAgain() throws Exception {
        core = new CoreFixture(connector, ONE_MIB);
        List<ExtractEvent> frames = List.of(
                ExtractEvent.newBuilder().setChange(upsert("c1", page("P1", "r1", 1))).build(),
                ExtractEvent.newBuilder().setChange(upsert("c2", large("P2"))).build(),
                ExtractEvent.newBuilder().setPassCompleted(PassCompleted.getDefaultInstance()).build());
        connector.watchScripts.add(new WritingConnector.WatchScript(frames, null));
        connector.watchScripts.add(new WritingConnector.WatchScript(frames, null));

        String runId = core.stub.startWatch(StartWatchRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION)
                .build()).getRun().getRunId();
        core.stub.withDeadlineAfter(10, TimeUnit.SECONDS)
                .watchRun(WatchRunRequest.newBuilder().setRunId(runId).build()).forEachRemaining(frame -> { });

        Run run = core.stub.getRun(GetRunRequest.newBuilder().setRunId(runId).build()).getRun();
        assertThat(run.getState()).isEqualTo(RunState.RUN_STATE_FAILED);
        assertThat(run.getError().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED.value());
        assertThat(run.getError().getMessage()).startsWith("gRPC message exceeds maximum size " + MIB + ": ");
        assertThat(connector.calls).filteredOn(WatchOpen.class::isInstance).hasSize(1);
        assertThat(row("P1").getRevisionId()).isEqualTo("r1");
    }

    @Test
    void aDeliveryLargerThanTheSinkAcceptsFailsItsRowAloneAndTheBindingGoesOn() throws Exception {
        core = new CoreFixture(connector, UNLIMITED);
        bind(ONE_MIB);
        // P0 is refused as the first delivery of its stream, P2 after the sink has answered on it.
        record(large("P0"));
        record(page("P1", "r1", 1));
        record(large("P2"));
        record(page("P3", "r1", 1));

        core.service.deliveries().deliverDue();

        String message = "the delivery is larger than the sink accepts: RESOURCE_EXHAUSTED: "
                + "gRPC message exceeds maximum size " + MIB + ": ";
        assertFailed("P0", message);
        assertDelivered("P1");
        assertFailed("P2", message);
        assertDelivered("P3");
        assertThat(received()).containsExactly("P1", "P3");

        record(page("P4", "r1", 1));
        core.service.deliveries().deliverDue();

        assertDelivered("P4");
        assertThat(received()).containsExactly("P1", "P3", "P4");
    }

    @Test
    void inlineContentLargerThanTheSinkAcceptsIsDeliveredByClaimCheckAndReadAsAStream() throws Exception {
        core = new CoreFixture(connector, UNLIMITED);
        bind(ONE_MIB);
        ByteString bytes = ByteString.copyFrom(new byte[2 * MIB]);
        record(page("P1", "r1", 1).toBuilder().setContent(Content.newBuilder().setInline(bytes)).build());

        core.service.deliveries().deliverDue();

        assertDelivered("P1");
        Content delivered = sink.received.getFirst().getChange().getEntity().getContent();
        assertThat(delivered).isEqualTo(Content.newBuilder().setSizeBytes(2 * MIB)
                .setReference(ClaimChecks.mint(ref("page", "P1"), "r1")).build());
        assertThat(row("P1").getContent()).isEqualTo(delivered);
        ByteString read = ByteString.EMPTY;
        Iterator<ReadContentResponse> frames = EntityServiceGrpc.newBlockingStub(core.channel())
                .readContent(ReadContentRequest.newBuilder().setReference(delivered.getReference()).build());
        while (frames.hasNext()) {
            ReadContentResponse frame = frames.next();
            assertThat(frame.getSerializedSize()).isLessThan(MIB);
            read = read.concat(frame.getChunk());
        }
        assertThat(read).isEqualTo(bytes);
    }

    @Test
    void anEntityFetchedAgainThatIsLargerThanTheCoreAcceptsFailsItsRowAloneAndTheBindingGoesOn() throws Exception {
        core = new CoreFixture(connector, ONE_MIB);
        bind(UNLIMITED);
        record(page("P1", "r1", 1));
        core.payloads.remove(row("P1").getAssetId());
        connector.fetched = large("P1");
        record(page("P2", "r1", 1));

        core.service.deliveries().deliverDue();

        assertFailed("P1", "the entity fetched again is larger than the core accepts: RESOURCE_EXHAUSTED: "
                + "gRPC message exceeds maximum size " + MIB + ": ");
        assertDelivered("P2");
        assertThat(received()).containsExactly("P2");
    }
}
