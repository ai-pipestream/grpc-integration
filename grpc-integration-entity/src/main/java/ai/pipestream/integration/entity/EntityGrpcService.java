package ai.pipestream.integration.entity;

import ai.pipestream.integration.catalog.Catalog;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ActionDescriptor;
import ai.pipestream.integration.v1.ActionScope;
import ai.pipestream.integration.v1.ActionSupport;
import ai.pipestream.integration.v1.ConnectionContext;
import ai.pipestream.integration.v1.ConnectorRegistration;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.DiscoverEntitiesRequest;
import ai.pipestream.integration.v1.DiscoverEntitiesResponse;
import ai.pipestream.integration.v1.DiscoverRequest;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.FetchEntityRequest;
import ai.pipestream.integration.v1.FetchEntityResponse;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.HookRegistration;
import ai.pipestream.integration.v1.InlineConnection;
import ai.pipestream.integration.v1.KindRef;
import ai.pipestream.integration.v1.ListActionsRequest;
import ai.pipestream.integration.v1.ListActionsResponse;
import ai.pipestream.integration.v1.ListHooksRequest;
import ai.pipestream.integration.v1.ListHooksResponse;
import ai.pipestream.integration.v1.ProbeConnectionRequest;
import ai.pipestream.integration.v1.ProbeConnectionResponse;
import ai.pipestream.integration.v1.ProbeRequest;
import ai.pipestream.integration.v1.ProbeResponse;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.MethodDescriptor;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

/**
 * Serves {@code EntityService}: it resolves saved connections from the
 * catalog, runs the PRE hooks registered around an action and calls the
 * connector, so callers never hold secrets. {@code ListActions} lists the
 * actions whose rpc this service serves: probe, discover and fetch. The
 * other rpcs answer UNIMPLEMENTED.
 */
public final class EntityGrpcService extends EntityServiceGrpc.EntityServiceImplBase implements AutoCloseable {

    /** Deadline of a hook that names no timeout of its own. */
    public static final Duration DEFAULT_HOOK_TIMEOUT = Duration.ofSeconds(30);

    /** The connector actions this service runs, with the rpc that runs each. */
    private static final Map<Action, MethodDescriptor<?, ?>> SERVED = Map.of(
            Action.ACTION_PROBE, EntityServiceGrpc.getProbeConnectionMethod(),
            Action.ACTION_DISCOVER, EntityServiceGrpc.getDiscoverEntitiesMethod(),
            Action.ACTION_FETCH, EntityServiceGrpc.getFetchEntityMethod());

    private final Catalog catalog;
    private final Connectors connectors;
    private final PreHooks hooks;

    /**
     * Creates the service on plaintext channels and {@link #DEFAULT_HOOK_TIMEOUT}.
     *
     * @param catalog the catalog the connections, connectors and hooks come from
     */
    public EntityGrpcService(Catalog catalog) {
        this(catalog, target -> ManagedChannelBuilder.forTarget(target).usePlaintext().build(),
                DEFAULT_HOOK_TIMEOUT);
    }

    /**
     * Creates the service.
     *
     * @param catalog the catalog the connections, connectors and hooks come from
     * @param endpoints gives a channel for a connector's or a hook's gRPC target
     * @param hookTimeout the deadline of a hook that names no timeout of its own
     */
    public EntityGrpcService(Catalog catalog, Function<String, ManagedChannel> endpoints, Duration hookTimeout) {
        this.catalog = catalog;
        this.connectors = new Connectors(catalog, endpoints);
        this.hooks = new PreHooks(catalog, connectors::channel, hookTimeout);
    }

    /** Shuts down the channels to the connectors and hooks. */
    @Override
    public void close() {
        connectors.close();
    }

    @Override
    public void listActions(ListActionsRequest request, StreamObserver<ListActionsResponse> observer) {
        try {
            KindRef subject = switch (request.getSubjectCase()) {
                case REF -> KindRef.newBuilder().setConnectorId(request.getRef().getConnectorId())
                        .setKind(request.getRef().getKind()).build();
                case KIND -> request.getKind();
                default -> throw EntityErrors.invalid("set ref or kind");
            };
            ConnectorRegistration registration = connectors.registration(subject.getConnectorId());
            EntityKind kind = registration.getConnector().getKindsList().stream()
                    .filter(declared -> declared.getKind().equals(subject.getKind())).findFirst()
                    .orElseThrow(() -> EntityErrors.notFound("kind " + subject.getKind() + " of connector "
                            + subject.getConnectorId()));
            observer.onNext(ListActionsResponse.newBuilder().addAllActions(actions(kind, subject)).build());
            observer.onCompleted();
        } catch (RuntimeException e) {
            EntityErrors.fail(observer, e);
        }
    }

    /** The served actions of a kind, in Action enum order, with the hooks registered on each. */
    private List<ActionDescriptor> actions(EntityKind kind, KindRef subject) {
        List<ActionDescriptor> actions = new ArrayList<>();
        actions.add(ActionDescriptor.newBuilder().setAction(Action.ACTION_PROBE)
                .setScope(ActionScope.ACTION_SCOPE_CONNECTION).setRpc(rpc(Action.ACTION_PROBE)).build());
        for (Action action : List.of(Action.ACTION_DISCOVER, Action.ACTION_FETCH)) {
            Optional<ActionSupport> support = kind.getActionsList().stream()
                    .filter(declared -> declared.getAction() == action).findFirst();
            if (support.isPresent()) {
                actions.add(ActionDescriptor.newBuilder().setAction(action)
                        .setScope(action == Action.ACTION_FETCH
                                ? ActionScope.ACTION_SCOPE_ENTITY : ActionScope.ACTION_SCOPE_CONNECTION)
                        .setRpc(rpc(action)).setOptionsType(support.get().getOptionsType()).setHookable(true)
                        .addAllHookIds(hookIds(subject, action)).build());
            }
        }
        return actions;
    }

    private static String rpc(Action action) {
        MethodDescriptor<?, ?> method = SERVED.get(action);
        return method.getServiceName() + "." + method.getBareMethodName();
    }

    /** The hooks registered on an action of a kind, in run order. */
    private List<String> hookIds(KindRef subject, Action action) {
        List<String> ids = new ArrayList<>();
        String page = "";
        do {
            ListHooksResponse listed = catalog.listHooks(ListHooksRequest.newBuilder()
                    .setConnectorId(subject.getConnectorId()).setAction(action).setPageToken(page).build());
            for (HookRegistration hook : listed.getHooksList()) {
                if (hook.getKindsCount() == 0 || hook.getKindsList().contains(subject.getKind())) {
                    ids.add(hook.getHookId());
                }
            }
            page = listed.getNextPageToken();
        } while (!page.isEmpty());
        return ids;
    }

    @Override
    public void probeConnection(ProbeConnectionRequest request, StreamObserver<ProbeConnectionResponse> observer) {
        try {
            HookChain.refuseReentry("ProbeConnection");
            ProbeResponse result = switch (request.getTargetCase()) {
                case CONNECTION_ID -> probeSaved(request.getConnectionId(), request.getLimit());
                case INLINE -> probeInline(request.getInline(), request.getLimit());
                default -> throw EntityErrors.invalid("set connection_id or inline");
            };
            observer.onNext(ProbeConnectionResponse.newBuilder().setResult(result).build());
            observer.onCompleted();
        } catch (RuntimeException e) {
            EntityErrors.fail(observer, e);
        }
    }

    /** Probes a saved connection and records how the probe ended on its row. */
    private ProbeResponse probeSaved(String connectionId, int limit) {
        Connectors.Resolved connection = connectors.saved(connectionId);
        ProbeResponse result;
        try {
            result = connection.connector().probe(ProbeRequest.newBuilder()
                    .setConnection(connection.context()).setLimit(limit).build());
        } catch (StatusRuntimeException e) {
            catalog.recordProbe(connectionId, "the connector answered " + e.getStatus().getCode() + ": "
                    + e.getStatus().getDescription());
            throw e;
        }
        catalog.recordProbe(connectionId, result.getOk() ? "" : result.getErrorMessage());
        return result;
    }

    /** Probes a connection given inline; nothing is stored. */
    private ProbeResponse probeInline(InlineConnection inline, int limit) {
        if (inline.getConnectorId().isEmpty()) {
            throw EntityErrors.invalid("inline.connector_id is required");
        }
        ConnectorServiceGrpc.ConnectorServiceBlockingStub connector =
                connectors.connector(connectors.registration(inline.getConnectorId()));
        ConnectionContext.Builder context = ConnectionContext.newBuilder();
        if (inline.hasSettings()) {
            context.setSettings(inline.getSettings());
        }
        if (inline.hasSecrets()) {
            context.setSecrets(inline.getSecrets());
        }
        return connector.probe(ProbeRequest.newBuilder().setConnection(context).setLimit(limit).build());
    }

    @Override
    public void discoverEntities(DiscoverEntitiesRequest request,
            StreamObserver<DiscoverEntitiesResponse> observer) {
        try {
            HookChain.refuseReentry("DiscoverEntities");
            Connectors.Resolved connection = connectors.saved(request.getConnectionId());
            if (request.hasParent()) {
                sameConnection(request.getParent(), connection, "parent");
            }
            hooks.run(new PreHooks.Call(Action.ACTION_DISCOVER, connection.connectorId(),
                    request.getConnectionId(), Set.copyOf(request.getKindsList()), "", request),
                    outcome -> observer.onNext(DiscoverEntitiesResponse.newBuilder().setHook(outcome).build()));
            DiscoverRequest.Builder discover = DiscoverRequest.newBuilder().setConnection(connection.context())
                    .addAllKinds(request.getKindsList()).setLimit(request.getLimit());
            if (request.hasParent()) {
                discover.setParent(request.getParent());
            }
            if (request.hasOptions()) {
                discover.setOptions(request.getOptions());
            }
            connection.connector().discover(discover.build()).forEachRemaining(found -> observer.onNext(
                    DiscoverEntitiesResponse.newBuilder().setEntity(found.getEntity()).build()));
            observer.onCompleted();
        } catch (RuntimeException e) {
            EntityErrors.fail(observer, e);
        }
    }

    @Override
    public void fetchEntity(FetchEntityRequest request, StreamObserver<FetchEntityResponse> observer) {
        try {
            HookChain.refuseReentry("FetchEntity");
            if (!request.hasRef()) {
                throw EntityErrors.invalid("ref is required");
            }
            EntityRef ref = request.getRef();
            Connectors.Resolved connection = connectors.saved(ref.getConnectionId());
            sameConnection(ref, connection, "ref");
            hooks.run(new PreHooks.Call(Action.ACTION_FETCH, connection.connectorId(), ref.getConnectionId(),
                    Set.of(ref.getKind()), "", request),
                    outcome -> observer.onNext(FetchEntityResponse.newBuilder().setHook(outcome).build()));
            FetchRequest.Builder fetch = FetchRequest.newBuilder().setConnection(connection.context()).setRef(ref)
                    .setRevisionId(request.getRevisionId()).setIncludeContent(request.getIncludeContent())
                    .setMaxBytes(request.getMaxBytes()).setIncludeSecurity(request.getIncludeSecurity());
            if (request.hasOptions()) {
                fetch.setOptions(request.getOptions());
            }
            connection.connector().fetch(fetch.build()).forEachRemaining(frame -> observer.onNext(
                    FetchEntityResponse.newBuilder().setFrame(frame.getFrame()).build()));
            observer.onCompleted();
        } catch (RuntimeException e) {
            EntityErrors.fail(observer, e);
        }
    }

    /** Refuses a ref that names another connector or connection than the one resolved. */
    private static void sameConnection(EntityRef ref, Connectors.Resolved connection, String field) {
        if (!ref.getConnectorId().equals(connection.connectorId())) {
            throw EntityErrors.invalid(field + ".connector_id is " + ref.getConnectorId() + ", but connection "
                    + connection.connection().getConnectionId() + " belongs to connector "
                    + connection.connectorId());
        }
        if (!ref.getConnectionId().isEmpty()
                && !ref.getConnectionId().equals(connection.connection().getConnectionId())) {
            throw EntityErrors.invalid(field + ".connection_id must be " + connection.connection().getConnectionId());
        }
    }
}
