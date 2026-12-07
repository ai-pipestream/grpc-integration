package ai.pipestream.integration.catalog;

import ai.pipestream.integration.v1.CatalogServiceGrpc;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.GetConnectionRequest;
import ai.pipestream.integration.v1.ListConnectorsRequest;
import ai.pipestream.integration.v1.ListSinksRequest;
import ai.pipestream.integration.v1.PutSinkBindingRequest;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import ai.pipestream.integration.v1.RegisterSinkRequest;
import ai.pipestream.integration.v1.SinkBinding;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ClientCalls;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.TreeMap;

import static ai.pipestream.integration.catalog.CatalogFixtures.confluence;
import static ai.pipestream.integration.catalog.CatalogFixtures.failure;
import static ai.pipestream.integration.catalog.CatalogFixtures.reason;
import static ai.pipestream.integration.catalog.CatalogFixtures.s3;
import static ai.pipestream.integration.catalog.CatalogFixtures.secrets;
import static ai.pipestream.integration.catalog.CatalogFixtures.settings;
import static ai.pipestream.integration.catalog.CatalogFixtures.sinkSecrets;
import static ai.pipestream.integration.catalog.CatalogFixtures.sinkSettings;
import static org.assertj.core.api.Assertions.assertThat;

/** The catalog called as {@code CatalogService} over a channel. */
class CatalogGrpcServiceTest extends CatalogTestBase {

    private ManagedChannel channel;
    private CatalogServiceGrpc.CatalogServiceBlockingStub calls;

    @BeforeEach
    void serveCatalog() throws Exception {
        serve("catalog", new CatalogGrpcService(catalog));
        channel = channel("catalog");
        calls = CatalogServiceGrpc.newBlockingStub(channel);
    }

    @AfterEach
    void closeChannel() {
        channel.shutdownNow();
    }

    private static <Q, R> Status.Code callWithAnEmptyRequest(ManagedChannel channel, MethodDescriptor<Q, R> method) {
        Q request = ((MethodDescriptor.PrototypeMarshaller<Q>) method.getRequestMarshaller()).getMessagePrototype();
        try {
            ClientCalls.blockingUnaryCall(channel, method, CallOptions.DEFAULT, request);
            return Status.Code.OK;
        } catch (StatusRuntimeException e) {
            return e.getStatus().getCode();
        }
    }

    @Test
    void aConnectorAConnectionASinkAndABindingAreStoredThroughTheService() throws Exception {
        connector("confluence", confluence());
        sink("s3", s3());

        calls.registerConnector(RegisterConnectorRequest.newBuilder().setEndpoint("confluence").build());
        Connection created = calls.createConnection(CreateConnectionRequest.newBuilder()
                .setConnection(Connection.newBuilder().setConnectionId("c1").setConnectorId("confluence")
                        .setSettings(settings("https://c1.example"))
                        .setSecrets(secrets(Map.of("token", "tok-1")))).build()).getConnection();
        calls.registerSink(RegisterSinkRequest.newBuilder().setEndpoint("s3").build());
        SinkBinding bound = calls.putSinkBinding(PutSinkBindingRequest.newBuilder()
                .setBinding(SinkBinding.newBuilder().setSinkId("s3").setConnectionId("c1")
                        .setSettings(sinkSettings("bucket"))
                        .setSecrets(sinkSecrets(Map.of("access_key", "AK")))).build()).getBinding();

        assertThat(calls.listConnectors(ListConnectorsRequest.getDefaultInstance()).getConnectorsList())
                .extracting(registration -> registration.getConnector().getConnectorId())
                .containsExactly("confluence");
        assertThat(calls.listSinks(ListSinksRequest.getDefaultInstance()).getSinksCount()).isEqualTo(1);
        assertThat(created.hasSecrets()).isFalse();
        assertThat(created.getStoredSecretsList()).containsExactly("token");
        assertThat(calls.getConnection(GetConnectionRequest.newBuilder().setConnectionId("c1").build())
                .getConnection()).isEqualTo(created);
        assertThat(bound.hasSecrets()).isFalse();
        assertThat(bound.getStoredSecretsList()).containsExactly("access_key");
        assertThat(bound.getStartPosition()).isPositive();
    }

    @Test
    void aRefusalReachesTheCallerWithItsCodeAndReason() throws Exception {
        connector("confluence-a", confluence());
        connector("confluence-b", confluence());
        calls.registerConnector(RegisterConnectorRequest.newBuilder().setEndpoint("confluence-a").build());

        StatusRuntimeException refused = failure(() -> calls.registerConnector(
                RegisterConnectorRequest.newBuilder().setEndpoint("confluence-b").build()));
        StatusRuntimeException missing = failure(() -> calls.getConnection(
                GetConnectionRequest.newBuilder().setConnectionId("unknown").build()));

        assertThat(refused.getStatus().getCode()).isEqualTo(Status.Code.ALREADY_EXISTS);
        assertThat(reason(refused)).isEqualTo("CONNECTOR_EXISTS");
        assertThat(missing.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(missing.getStatus().getDescription()).isEqualTo("connection unknown not found");
    }

    @Test
    void everyCallOfTheContractIsServed() {
        Map<String, Status.Code> answers = new TreeMap<>();
        for (MethodDescriptor<?, ?> method : CatalogServiceGrpc.getServiceDescriptor().getMethods()) {
            answers.put(method.getBareMethodName(), callWithAnEmptyRequest(channel, method));
        }

        assertThat(answers).hasSize(22).doesNotContainValue(Status.Code.UNIMPLEMENTED)
                .doesNotContainValue(Status.Code.INTERNAL).doesNotContainValue(Status.Code.UNKNOWN);
        assertThat(answers).containsEntry("ListConnectors", Status.Code.OK)
                .containsEntry("ListHooks", Status.Code.OK)
                .containsEntry("ListSinks", Status.Code.OK)
                .containsEntry("ListSinkBindings", Status.Code.OK)
                .containsEntry("ListTransforms", Status.Code.OK)
                .containsEntry("ListConnections", Status.Code.OK)
                .containsEntry("PutTransform", Status.Code.INVALID_ARGUMENT)
                .containsEntry("RegisterConnector", Status.Code.INVALID_ARGUMENT)
                .containsEntry("PutSinkBinding", Status.Code.INVALID_ARGUMENT);
    }
}
