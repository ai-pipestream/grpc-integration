package ai.pipestream.integration.entity;

import static ai.pipestream.integration.entity.WritingConnector.page;
import static ai.pipestream.integration.entity.WritingConnector.ref;
import static ai.pipestream.integration.entity.WritingConnector.upsert;
import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.DeliveryState;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.ListSinkBindingStatesRequest;
import ai.pipestream.integration.v1.PutSinkBindingRequest;
import ai.pipestream.integration.v1.RegisterSinkRequest;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.SinkBindingState;
import ai.pipestream.server.GrpcTransport;
import com.google.protobuf.Any;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import com.google.rpc.ErrorInfo;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Deliveries while a sink or a connector does not accept the core's call token. */
class CallTokenRefusedTest {

    private final WritingConnector connector = new WritingConnector();
    private final SinkDeliveryTest.FakeSink sink = new SinkDeliveryTest.FakeSink();
    private CoreFixture core;
    private Server sinkServer;

    @BeforeEach
    void start() throws Exception {
        core = new CoreFixture(connector, GrpcTransport.from(Map.of(GrpcTransport.ENV_SECURITY, "plaintext",
                GrpcTransport.ENV_CALL_TOKEN, "core-token")));
        serveSink(0, "core-token");
        core.catalog.registerSink(RegisterSinkRequest.newBuilder()
                .setEndpoint("localhost:" + sinkServer.getPort()).build());
        core.catalog.putSinkBinding(PutSinkBindingRequest.newBuilder().setBinding(SinkBinding.newBuilder()
                .setBindingId("b1").setSinkId("fake-sink").setConnectionId(CoreFixture.CONNECTION)
                .setSettings(Any.pack(Duration.getDefaultInstance()))
                .setSecrets(Any.pack(Timestamp.getDefaultInstance()))).build());
        new EntityRecorder(core.catalog, core.ledgerWrite, core.payloads).record(new EntityRecorder.Source(
                core.catalog.listConnectors().getConnectors(0), CoreFixture.CONNECTION, "run-1",
                Any.getDefaultInstance()), upsert("c1", page("P1", "r1", 5)));
    }

    @AfterEach
    void stop() {
        core.close();
        sinkServer.shutdownNow();
    }

    /** Serves the sink on a port, in place of the one before, to callers with the given tokens. */
    private void serveSink(int port, String tokens) throws Exception {
        if (sinkServer != null) {
            assertThat(sinkServer.shutdownNow().awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
        sinkServer = GrpcTransport.from(Map.of(GrpcTransport.ENV_SECURITY, "plaintext",
                GrpcTransport.ENV_AUTH_TOKENS, tokens)).server(port).addService(sink).build().start();
    }

    private Asset row() {
        return core.ledger.getAsset(GetAssetRequest.newBuilder().setRef(ref("page", "P1")).build()).getAsset();
    }

    /** How the core lists the binding. */
    private SinkBindingState state() {
        return core.stub.listSinkBindingStates(ListSinkBindingStatesRequest.newBuilder().addBindingIds("b1").build())
                .getStates(0);
    }

    /** Waits until a condition holds, failing after 30 seconds. */
    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + java.time.Duration.ofSeconds(30).toNanos();
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("waiting for " + what).isLessThan(deadline);
            Thread.sleep(10);
        }
    }

    @Test
    void aSinkThatRefusesTheCoresTokenPausesItsBindingAndGetsTheRowOnceItAcceptsIt() throws Exception {
        serveSink(sinkServer.getPort(), "another-token");

        core.service.deliveries().deliverDue();

        assertThat(core.service.deliveries().backoff("b1")).isPresent();
        SinkBindingState paused = state();
        assertThat(paused.getState()).isEqualTo(DeliveryState.DELIVERY_STATE_PAUSED);
        assertThat(paused.getPause().getLastFailure().getCode()).isEqualTo(Status.Code.UNAUTHENTICATED.value());
        assertThat(paused.getPause().getLastFailure().getMessage()).isNotBlank().doesNotContain("core-token");
        assertThat(sink.received).isEmpty();
        assertThat(row().getDeliveriesList()).isEmpty();

        serveSink(sinkServer.getPort(), "another-token,core-token");
        core.service.startDeliveries();

        await("the row delivered", () -> !row().getDeliveriesList().isEmpty());
        assertThat(row().getDeliveriesList()).singleElement().satisfies(entry -> {
            assertThat(entry.getDeliveredRowVersion()).isEqualTo(row().getRowVersion());
            assertThat(entry.getFailedRowVersion()).isZero();
        });
        assertThat(sink.received).hasSize(1);
        await("the binding no longer paused", () -> !state().hasPause());
        assertThat(state().getState()).isEqualTo(DeliveryState.DELIVERY_STATE_DELIVERING);
        assertThat(state().hasLastDeliveredAt()).isTrue();
    }

    @Test
    void aFetchRefusedForTheCoresTokenLeavesTheRowDue() {
        core.payloads.remove(row().getAssetId());
        connector.fetchFailure = unauthenticated(GrpcTransport.CALLER_UNAUTHENTICATED);

        core.service.deliveries().deliverDue();

        assertThat(core.service.deliveries().backoff("b1")).isPresent();
        assertThat(row().getDeliveriesList()).isEmpty();
    }

    @Test
    void aFetchRefusedForTheConnectionsCredentialsFailsTheRow() {
        core.payloads.remove(row().getAssetId());
        connector.fetchFailure = unauthenticated("UPSTREAM_UNAUTHENTICATED");

        core.service.deliveries().deliverDue();

        assertThat(core.service.deliveries().backoff("b1")).isEmpty();
        assertThat(row().getDeliveriesList()).singleElement().satisfies(entry -> {
            assertThat(entry.getFailedRowVersion()).isEqualTo(row().getRowVersion());
            assertThat(entry.getErrorMessage()).isEqualTo(
                    "fetching the entity again failed: UNAUTHENTICATED: UPSTREAM_UNAUTHENTICATED");
        });
    }

    private static StatusRuntimeException unauthenticated(String reason) {
        return StatusProto.toStatusRuntimeException(com.google.rpc.Status.newBuilder()
                .setCode(Status.Code.UNAUTHENTICATED.value()).setMessage(reason)
                .addDetails(Any.pack(ErrorInfo.newBuilder().setReason(reason).build())).build());
    }
}
