package ai.pipestream.integration.catalog;

import ai.pipestream.integration.v1.CatalogServiceGrpc;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.CreateConnectionResponse;
import ai.pipestream.integration.v1.DeleteConnectionRequest;
import ai.pipestream.integration.v1.DeleteConnectionResponse;
import ai.pipestream.integration.v1.DeleteSinkBindingRequest;
import ai.pipestream.integration.v1.DeleteSinkBindingResponse;
import ai.pipestream.integration.v1.DeleteTransformRequest;
import ai.pipestream.integration.v1.DeleteTransformResponse;
import ai.pipestream.integration.v1.GetConnectionRequest;
import ai.pipestream.integration.v1.GetConnectionResponse;
import ai.pipestream.integration.v1.GetSchemaRequest;
import ai.pipestream.integration.v1.GetSchemaResponse;
import ai.pipestream.integration.v1.GetTransformRequest;
import ai.pipestream.integration.v1.GetTransformResponse;
import ai.pipestream.integration.v1.ListConnectionsRequest;
import ai.pipestream.integration.v1.ListConnectionsResponse;
import ai.pipestream.integration.v1.ListConnectorsRequest;
import ai.pipestream.integration.v1.ListConnectorsResponse;
import ai.pipestream.integration.v1.ListHooksRequest;
import ai.pipestream.integration.v1.ListHooksResponse;
import ai.pipestream.integration.v1.ListSinkBindingsRequest;
import ai.pipestream.integration.v1.ListSinkBindingsResponse;
import ai.pipestream.integration.v1.ListSinksRequest;
import ai.pipestream.integration.v1.ListSinksResponse;
import ai.pipestream.integration.v1.ListTransformsRequest;
import ai.pipestream.integration.v1.ListTransformsResponse;
import ai.pipestream.integration.v1.PutSinkBindingRequest;
import ai.pipestream.integration.v1.PutSinkBindingResponse;
import ai.pipestream.integration.v1.PutTransformRequest;
import ai.pipestream.integration.v1.PutTransformResponse;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import ai.pipestream.integration.v1.RegisterConnectorResponse;
import ai.pipestream.integration.v1.RegisterHookRequest;
import ai.pipestream.integration.v1.RegisterHookResponse;
import ai.pipestream.integration.v1.RegisterSinkRequest;
import ai.pipestream.integration.v1.RegisterSinkResponse;
import ai.pipestream.integration.v1.UnregisterConnectorRequest;
import ai.pipestream.integration.v1.UnregisterConnectorResponse;
import ai.pipestream.integration.v1.UnregisterHookRequest;
import ai.pipestream.integration.v1.UnregisterHookResponse;
import ai.pipestream.integration.v1.UnregisterSinkRequest;
import ai.pipestream.integration.v1.UnregisterSinkResponse;
import ai.pipestream.integration.v1.UpdateConnectionRequest;
import ai.pipestream.integration.v1.UpdateConnectionResponse;
import io.grpc.stub.StreamObserver;
import java.util.function.Supplier;

/** Serves {@code CatalogService} from a {@link Catalog}. */
public final class CatalogGrpcService extends CatalogServiceGrpc.CatalogServiceImplBase {

    private final Catalog catalog;

    /**
     * Creates the service.
     *
     * @param catalog the catalog to serve
     */
    public CatalogGrpcService(Catalog catalog) {
        this.catalog = catalog;
    }

    @Override
    public void registerConnector(RegisterConnectorRequest request, StreamObserver<RegisterConnectorResponse> observer) {
        answer(observer, () -> catalog.registerConnector(request));
    }

    @Override
    public void unregisterConnector(UnregisterConnectorRequest request, StreamObserver<UnregisterConnectorResponse> observer) {
        answer(observer, () -> catalog.unregisterConnector(request));
    }

    @Override
    public void listConnectors(ListConnectorsRequest request, StreamObserver<ListConnectorsResponse> observer) {
        answer(observer, () -> catalog.listConnectors());
    }

    @Override
    public void getSchema(GetSchemaRequest request, StreamObserver<GetSchemaResponse> observer) {
        answer(observer, () -> catalog.getSchema(request));
    }

    @Override
    public void registerHook(RegisterHookRequest request, StreamObserver<RegisterHookResponse> observer) {
        answer(observer, () -> catalog.registerHook(request));
    }

    @Override
    public void unregisterHook(UnregisterHookRequest request, StreamObserver<UnregisterHookResponse> observer) {
        answer(observer, () -> catalog.unregisterHook(request));
    }

    @Override
    public void listHooks(ListHooksRequest request, StreamObserver<ListHooksResponse> observer) {
        answer(observer, () -> catalog.listHooks(request));
    }

    @Override
    public void registerSink(RegisterSinkRequest request, StreamObserver<RegisterSinkResponse> observer) {
        answer(observer, () -> catalog.registerSink(request));
    }

    @Override
    public void unregisterSink(UnregisterSinkRequest request, StreamObserver<UnregisterSinkResponse> observer) {
        answer(observer, () -> catalog.unregisterSink(request));
    }

    @Override
    public void listSinks(ListSinksRequest request, StreamObserver<ListSinksResponse> observer) {
        answer(observer, () -> catalog.listSinks());
    }

    @Override
    public void putSinkBinding(PutSinkBindingRequest request, StreamObserver<PutSinkBindingResponse> observer) {
        answer(observer, () -> catalog.putSinkBinding(request));
    }

    @Override
    public void listSinkBindings(ListSinkBindingsRequest request, StreamObserver<ListSinkBindingsResponse> observer) {
        answer(observer, () -> catalog.listSinkBindings(request));
    }

    @Override
    public void deleteSinkBinding(DeleteSinkBindingRequest request, StreamObserver<DeleteSinkBindingResponse> observer) {
        answer(observer, () -> catalog.deleteSinkBinding(request));
    }

    @Override
    public void putTransform(PutTransformRequest request, StreamObserver<PutTransformResponse> observer) {
        answer(observer, () -> catalog.putTransform(request));
    }

    @Override
    public void getTransform(GetTransformRequest request, StreamObserver<GetTransformResponse> observer) {
        answer(observer, () -> catalog.getTransform(request));
    }

    @Override
    public void listTransforms(ListTransformsRequest request, StreamObserver<ListTransformsResponse> observer) {
        answer(observer, () -> catalog.listTransforms(request));
    }

    @Override
    public void deleteTransform(DeleteTransformRequest request, StreamObserver<DeleteTransformResponse> observer) {
        answer(observer, () -> catalog.deleteTransform(request));
    }

    @Override
    public void createConnection(CreateConnectionRequest request, StreamObserver<CreateConnectionResponse> observer) {
        answer(observer, () -> catalog.createConnection(request));
    }

    @Override
    public void getConnection(GetConnectionRequest request, StreamObserver<GetConnectionResponse> observer) {
        answer(observer, () -> catalog.getConnection(request));
    }

    @Override
    public void listConnections(ListConnectionsRequest request, StreamObserver<ListConnectionsResponse> observer) {
        answer(observer, () -> catalog.listConnections(request));
    }

    @Override
    public void updateConnection(UpdateConnectionRequest request, StreamObserver<UpdateConnectionResponse> observer) {
        answer(observer, () -> catalog.updateConnection(request));
    }

    @Override
    public void deleteConnection(DeleteConnectionRequest request, StreamObserver<DeleteConnectionResponse> observer) {
        answer(observer, () -> catalog.deleteConnection(request));
    }

    private static <T> void answer(StreamObserver<T> observer, Supplier<T> call) {
        T response;
        try {
            response = call.get();
        } catch (RuntimeException failure) {
            CatalogErrors.fail(observer, failure);
            return;
        }
        observer.onNext(response);
        observer.onCompleted();
    }
}
