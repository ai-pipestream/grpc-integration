package ai.pipestream.integration.entity;

import ai.pipestream.integration.catalog.Catalog;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ActionDescriptor;
import ai.pipestream.integration.v1.ActionScope;
import ai.pipestream.integration.v1.ActionSupport;
import ai.pipestream.integration.v1.CancelRunRequest;
import ai.pipestream.integration.v1.CancelRunResponse;
import ai.pipestream.integration.v1.ConnectionContext;
import ai.pipestream.integration.v1.ConnectorRegistration;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.CustomAction;
import ai.pipestream.integration.v1.DiscoverEntitiesRequest;
import ai.pipestream.integration.v1.DiscoverEntitiesResponse;
import ai.pipestream.integration.v1.DiscoverRequest;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.FetchEntityRequest;
import ai.pipestream.integration.v1.FetchEntityResponse;
import ai.pipestream.integration.v1.FetchFrame;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.GetLineageRequest;
import ai.pipestream.integration.v1.GetLineageResponse;
import ai.pipestream.integration.v1.GetRunRequest;
import ai.pipestream.integration.v1.GetRunResponse;
import ai.pipestream.integration.v1.HookRegistration;
import ai.pipestream.integration.v1.InlineConnection;
import ai.pipestream.integration.v1.InvokeEntityActionRequest;
import ai.pipestream.integration.v1.InvokeEntityActionResponse;
import ai.pipestream.integration.v1.KindRef;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.ListActionsRequest;
import ai.pipestream.integration.v1.ListActionsResponse;
import ai.pipestream.integration.v1.ListHooksRequest;
import ai.pipestream.integration.v1.ListHooksResponse;
import ai.pipestream.integration.v1.ListRunsRequest;
import ai.pipestream.integration.v1.ListRunsResponse;
import ai.pipestream.integration.v1.ListSinkBindingStatesRequest;
import ai.pipestream.integration.v1.ListSinkBindingStatesResponse;
import ai.pipestream.integration.v1.MapEntityRequest;
import ai.pipestream.integration.v1.MapEntityResponse;
import ai.pipestream.integration.v1.ProbeConnectionRequest;
import ai.pipestream.integration.v1.ProbeConnectionResponse;
import ai.pipestream.integration.v1.ProjectEntityRequest;
import ai.pipestream.integration.v1.ProjectEntityResponse;
import ai.pipestream.integration.v1.ProbeRequest;
import ai.pipestream.integration.v1.ProbeResponse;
import ai.pipestream.integration.v1.ReadContentRequest;
import ai.pipestream.integration.v1.ReadContentResponse;
import ai.pipestream.integration.v1.ReconcileEntitiesRequest;
import ai.pipestream.integration.v1.ReconcileEntitiesResponse;
import ai.pipestream.integration.v1.ReconcileEntityScopeRequest;
import ai.pipestream.integration.v1.ReconcileEntityScopeResponse;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.StartExtractResponse;
import ai.pipestream.integration.v1.StartWatchRequest;
import ai.pipestream.integration.v1.StartWatchResponse;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import ai.pipestream.integration.v1.WriteEntityRequest;
import ai.pipestream.integration.v1.WriteEntityResponse;
import io.grpc.Channel;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

/**
 * Serves {@code EntityService}: it resolves saved connections from the
 * catalog, runs the PRE hooks registered around an action and calls the
 * connector, so callers never hold secrets. Custom actions and writes store
 * their receipts on the ledger, and the changes a custom action answers are
 * recorded there. Extract and watch runs record their passes on the ledger
 * and log every frame in a {@link RunStore}. POST hooks run on the rows the
 * ledger lists as due for them. What a pass listed in full can be reconciled after it, and the lineage of a recorded revision
 * is read from the ledger. The entities a discover or a fetch passes on are
 * not recorded and carry no Content.reference. {@code MapEntity} and
 * {@code ProjectEntity} apply a transform of the catalog to one recorded
 * revision and record what it derives, or answer it unrecorded as a dry run.
 * {@code ListActions} lists the actions of a kind: probe, discover, extract,
 * fetch, reconcile, map, project, write, watch and custom actions.
 * {@code ReadContent} streams the content bytes of a recorded revision, named
 * by the revision or by the claim check in its Content.reference; it runs no
 * hook, and a hook may call it. Once started, the recorded rows are delivered
 * to the sinks bound in the catalog, and {@code ListSinkBindingStates} lists
 * how the deliveries to each binding stand since then.
 */
public final class EntityGrpcService extends EntityServiceGrpc.EntityServiceImplBase implements AutoCloseable {

    /** Deadline of a hook that names no timeout of its own. */
    public static final Duration DEFAULT_HOOK_TIMEOUT = Duration.ofSeconds(30);

    /** The newest frames a run's log keeps when no number is given. */
    public static final int DEFAULT_RUN_LOG_FRAMES = 1_000_000;

    /** How long an ended run, a frame and a pass are kept when no time is given. */
    public static final Duration DEFAULT_RUN_RETENTION = Duration.ofDays(7);

    /** The most deliveries of a sink binding in flight at once when no number is given. */
    public static final int DEFAULT_DELIVERIES_IN_FLIGHT = SinkDeliveries.DEFAULT_IN_FLIGHT;

    /** The actions one rpc runs for every kind, with that rpc. */
    private static final Map<Action, MethodDescriptor<?, ?>> SERVED = Map.of(
            Action.ACTION_PROBE, EntityServiceGrpc.getProbeConnectionMethod(),
            Action.ACTION_DISCOVER, EntityServiceGrpc.getDiscoverEntitiesMethod(),
            Action.ACTION_EXTRACT, EntityServiceGrpc.getStartExtractMethod(),
            Action.ACTION_WATCH, EntityServiceGrpc.getStartWatchMethod(),
            Action.ACTION_FETCH, EntityServiceGrpc.getFetchEntityMethod(),
            Action.ACTION_MAP, EntityServiceGrpc.getMapEntityMethod(),
            Action.ACTION_PROJECT, EntityServiceGrpc.getProjectEntityMethod(),
            Action.ACTION_WRITE, EntityServiceGrpc.getWriteEntityMethod(),
            Action.ACTION_CUSTOM, EntityServiceGrpc.getInvokeEntityActionMethod());

    /** The served actions that act on a connection rather than on one entity. */
    private static final Set<Action> CONNECTION_ACTIONS = Set.of(Action.ACTION_DISCOVER, Action.ACTION_EXTRACT,
            Action.ACTION_WATCH);

    private final Catalog catalog;
    private final Connectors connectors;
    private final PreHooks hooks;
    private final CustomActions customActions;
    private final WriteEntities writes;
    private final RunLog runLog;
    private final Runs runs;
    private final RunRetention runRetention;
    private final Reconciles reconciles;
    private final LineageWalk lineage;
    private final PostHooks postHooks;
    private final SinkDeliveries deliveries;
    private final ContentReads contentReads;
    private final Transforms transforms;

    /**
     * Creates the service.
     *
     * @param catalog the catalog the connections, connectors and hooks come from
     * @param ledger a channel serving {@code LedgerService} and {@code LedgerWriteService}
     * @param runs where the runs and their logs are kept; closed by the caller
     * @param runLogFrames the most frames each run's log keeps, the newest; older ones are pruned
     * @param runRetention how long an ended run is kept, and the frames and passes of a run that goes on
     * @param payloads where the envelopes of the rows written are kept; closed by the caller
     * @param endpoints gives a channel for a connector's, a hook's or a sink's gRPC target
     * @param hookTimeout the deadline of a hook that names no timeout of its own
     * @param deliveriesInFlight the most deliveries of a sink binding in flight at once
     */
    public EntityGrpcService(Catalog catalog, Channel ledger, RunStore runs, int runLogFrames,
            Duration runRetention, PayloadStore payloads, Function<String, ManagedChannel> endpoints, Duration hookTimeout,
            int deliveriesInFlight) {
        this.catalog = catalog;
        this.connectors = new Connectors(catalog, endpoints);
        this.hooks = new PreHooks(catalog, connectors::channel, hookTimeout);
        EntityRecorder recorder = new EntityRecorder(catalog, LedgerWriteServiceGrpc.newBlockingStub(ledger),
                payloads);
        Refetches refetches = new Refetches(connectors, recorder, LedgerServiceGrpc.newBlockingStub(ledger));
        this.postHooks = new PostHooks(catalog, connectors, recorder, refetches, payloads,
                LedgerServiceGrpc.newBlockingStub(ledger), LedgerServiceGrpc.newStub(ledger),
                LedgerWriteServiceGrpc.newBlockingStub(ledger), hookTimeout, LedgerWorkers.DEFAULT_POLL);
        this.customActions = new CustomActions(connectors, hooks, recorder);
        this.writes = new WriteEntities(connectors, hooks, recorder, LedgerServiceGrpc.newBlockingStub(ledger));
        this.lineage = new LineageWalk(LedgerServiceGrpc.newBlockingStub(ledger));
        this.contentReads = new ContentReads(connectors, recorder, payloads,
                LedgerServiceGrpc.newBlockingStub(ledger), lineage);
        this.runLog = new RunLog(runs, runLogFrames);
        AccessRefresh accessRefresh = new AccessRefresh(catalog, LedgerWriteServiceGrpc.newBlockingStub(ledger));
        this.runs = new Runs(connectors, hooks, recorder, LedgerWriteServiceGrpc.newBlockingStub(ledger),
                LedgerServiceGrpc.newBlockingStub(ledger), LedgerServiceGrpc.newStub(ledger), runLog, accessRefresh);
        this.runRetention = new RunRetention(runs, runRetention, InstantSource.system());
        this.reconciles = new Reconciles(connectors, hooks, runs,
                new MarkerReconciler(LedgerWriteServiceGrpc.newBlockingStub(ledger), recorder));
        this.transforms = new Transforms(catalog, hooks, recorder,
                new TransformInputs(connectors, recorder, payloads, LedgerServiceGrpc.newBlockingStub(ledger),
                        lineage),
                new Supersedes(LedgerServiceGrpc.newBlockingStub(ledger), recorder));
        this.deliveries = new SinkDeliveries(catalog, connectors, recorder, refetches, payloads,
                LedgerServiceGrpc.newBlockingStub(ledger), LedgerServiceGrpc.newStub(ledger),
                LedgerWriteServiceGrpc.newBlockingStub(ledger), accessRefresh, deliveriesInFlight,
                LedgerWorkers.DEFAULT_POLL);
    }

    /** Runs again the pass of every run the store holds as RUNNING: runs a stopped process left behind. */
    public void resumeRuns() {
        runs.resumeInterrupted();
    }

    /** Starts removing the runs, frames and passes older than the retention time. */
    public void startRunRetention() {
        runRetention.start();
    }

    /**
     * Starts delivering the recorded rows to the bound sinks, after refreshing
     * the access of the connections that bindings with resolve_access deliver.
     */
    public void startDeliveries() {
        deliveries.start();
    }

    /** Starts running the POST hooks on the recorded rows that are due for them. */
    public void startPostHooks() {
        postHooks.start();
    }

    /**
     * The runner of the POST hooks, for tests that run a round themselves.
     *
     * @return the runner
     */
    PostHooks postHooks() {
        return postHooks;
    }

    /**
     * The sink deliverer, for tests that run a round themselves.
     *
     * @return the deliverer
     */
    SinkDeliveries deliveries() {
        return deliveries;
    }

    /** Stops the hooks, the deliveries and the passes in progress, leaving their runs RUNNING, and shuts down the channels. */
    @Override
    public void close() {
        postHooks.close();
        deliveries.close();
        runs.close();
        runRetention.close();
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
            observer.onNext(ListActionsResponse.newBuilder().addAllActions(actions(registration, kind, subject)).build());
            observer.onCompleted();
        } catch (RuntimeException e) {
            EntityErrors.fail(observer, e);
        }
    }

    /** The served actions of a kind, in Action enum order, with the hooks registered on each. */
    private List<ActionDescriptor> actions(ConnectorRegistration registration, EntityKind kind, KindRef subject) {
        List<ActionDescriptor> actions = new ArrayList<>();
        actions.add(ActionDescriptor.newBuilder().setAction(Action.ACTION_PROBE)
                .setScope(ActionScope.ACTION_SCOPE_CONNECTION).setRpc(rpc(Action.ACTION_PROBE)).build());
        for (Action action : List.of(Action.ACTION_DISCOVER, Action.ACTION_EXTRACT, Action.ACTION_FETCH,
                Action.ACTION_RECONCILE, Action.ACTION_MAP, Action.ACTION_PROJECT, Action.ACTION_WRITE,
                Action.ACTION_WATCH)) {
            if (action == Action.ACTION_RECONCILE) {
                actions.add(reconcile(kind, subject));
                continue;
            }
            if (action == Action.ACTION_MAP || action == Action.ACTION_PROJECT) {
                actions.add(ActionDescriptor.newBuilder().setAction(action)
                        .setScope(ActionScope.ACTION_SCOPE_ENTITY).setRpc(rpc(action)).setCore(true)
                        .setHookable(true).addAllHookIds(hookIds(subject, action, "")).build());
                continue;
            }
            Optional<ActionSupport> support = kind.getActionsList().stream()
                    .filter(declared -> declared.getAction() == action).findFirst();
            if (support.isPresent()) {
                ActionDescriptor.Builder descriptor = ActionDescriptor.newBuilder().setAction(action)
                        .setScope(CONNECTION_ACTIONS.contains(action)
                                ? ActionScope.ACTION_SCOPE_CONNECTION : ActionScope.ACTION_SCOPE_ENTITY)
                        .setRpc(rpc(action)).setOptionsType(support.get().getOptionsType()).setHookable(true)
                        .addAllHookIds(hookIds(subject, action, ""));
                if (action == Action.ACTION_WRITE) {
                    descriptor.setWriteType(kind.getCapabilities().getWriteType());
                }
                actions.add(descriptor.build());
            }
        }
        for (CustomAction custom : registration.getConnector().getCustomActionsList()) {
            if (custom.getKindsCount() == 0 || custom.getKindsList().contains(kind.getKind())) {
                actions.add(ActionDescriptor.newBuilder().setAction(Action.ACTION_CUSTOM)
                        .setScope(custom.getKindsCount() == 0
                                ? ActionScope.ACTION_SCOPE_CONNECTION : ActionScope.ACTION_SCOPE_ENTITY)
                        .setRpc(rpc(Action.ACTION_CUSTOM)).setHookable(true)
                        .addAllHookIds(hookIds(subject, Action.ACTION_CUSTOM, custom.getCustomActionId()))
                        .setCustomAction(custom).build());
            }
        }
        return actions;
    }

    /** RECONCILE, which the core runs on every kind: by scope for a scoped kind, over the connection for any other. */
    private ActionDescriptor reconcile(EntityKind kind, KindRef subject) {
        return ActionDescriptor.newBuilder().setAction(Action.ACTION_RECONCILE)
                .setScope(ActionScope.ACTION_SCOPE_CONNECTION)
                .setRpc(rpc(kind.getScoped() ? EntityServiceGrpc.getReconcileEntityScopeMethod()
                        : EntityServiceGrpc.getReconcileEntitiesMethod()))
                .setCore(true).setHookable(true).addAllHookIds(hookIds(subject, Action.ACTION_RECONCILE, ""))
                .build();
    }

    private static String rpc(Action action) {
        return rpc(SERVED.get(action));
    }

    private static String rpc(MethodDescriptor<?, ?> method) {
        return method.getServiceName() + "." + method.getBareMethodName();
    }

    /** The hooks registered on an action of a kind (and custom action, when one is named), in run order. */
    private List<String> hookIds(KindRef subject, Action action, String customActionId) {
        List<String> ids = new ArrayList<>();
        String page = "";
        do {
            ListHooksResponse listed = catalog.listHooks(ListHooksRequest.newBuilder()
                    .setConnectorId(subject.getConnectorId()).setAction(action).setPageToken(page).build());
            for (HookRegistration hook : listed.getHooksList()) {
                if ((hook.getKindsCount() == 0 || hook.getKindsList().contains(subject.getKind()))
                        && (hook.getCustomActionId().isEmpty() || hook.getCustomActionId().equals(customActionId))) {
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
                    DiscoverEntitiesResponse.newBuilder().setEntity(withoutReference(found.getEntity())).build()));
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
            connection.connector().fetch(fetch.build()).forEachRemaining(response -> {
                FetchFrame frame = response.getFrame();
                observer.onNext(FetchEntityResponse.newBuilder().setFrame(frame.hasEntity()
                        ? frame.toBuilder().setEntity(withoutReference(frame.getEntity())).build() : frame).build());
            });
            observer.onCompleted();
        } catch (RuntimeException e) {
            EntityErrors.fail(observer, e);
        }
    }

    /** A connector's entity as it is passed on when it is not recorded: without the reference of its content. */
    private static Entity withoutReference(Entity entity) {
        return entity.getContent().hasReference() ? entity.toBuilder()
                .setContent(entity.getContent().toBuilder().clearReference()).build() : entity;
    }

    @Override
    public void readContent(ReadContentRequest request, StreamObserver<ReadContentResponse> observer) {
        try {
            contentReads.read(request, observer);
            observer.onCompleted();
        } catch (RuntimeException e) {
            EntityErrors.fail(observer, e);
        }
    }

    @Override
    public void startExtract(StartExtractRequest request, StreamObserver<StartExtractResponse> observer) {
        try {
            HookChain.refuseReentry("StartExtract");
            observer.onNext(StartExtractResponse.newBuilder().setRun(runs.startExtract(request)).build());
            observer.onCompleted();
        } catch (RuntimeException e) {
            EntityErrors.fail(observer, e);
        }
    }

    @Override
    public void startWatch(StartWatchRequest request, StreamObserver<StartWatchResponse> observer) {
        try {
            HookChain.refuseReentry("StartWatch");
            observer.onNext(StartWatchResponse.newBuilder().setRun(runs.startWatch(request)).build());
            observer.onCompleted();
        } catch (RuntimeException e) {
            EntityErrors.fail(observer, e);
        }
    }

    @Override
    public void getRun(GetRunRequest request, StreamObserver<GetRunResponse> observer) {
        try {
            observer.onNext(GetRunResponse.newBuilder().setRun(runs.current(request.getRunId())).build());
            observer.onCompleted();
        } catch (RuntimeException e) {
            EntityErrors.fail(observer, e);
        }
    }

    @Override
    public void listRuns(ListRunsRequest request, StreamObserver<ListRunsResponse> observer) {
        try {
            observer.onNext(RunPages.page(runs.all(), request));
            observer.onCompleted();
        } catch (RuntimeException e) {
            EntityErrors.fail(observer, e);
        }
    }

    @Override
    public void watchRun(WatchRunRequest request, StreamObserver<WatchRunResponse> observer) {
        try {
            runLog.watch(request, runs::current, observer);
        } catch (RuntimeException e) {
            EntityErrors.fail(observer, e);
        }
    }

    @Override
    public void cancelRun(CancelRunRequest request, StreamObserver<CancelRunResponse> observer) {
        try {
            HookChain.refuseReentry("CancelRun");
            observer.onNext(CancelRunResponse.newBuilder().setRun(runs.cancel(request.getRunId())).build());
            observer.onCompleted();
        } catch (RuntimeException e) {
            EntityErrors.fail(observer, e);
        }
    }

    @Override
    public void reconcileEntities(ReconcileEntitiesRequest request,
            StreamObserver<ReconcileEntitiesResponse> observer) {
        try {
            HookChain.refuseReentry("ReconcileEntities");
            observer.onNext(reconciles.entities(request));
            observer.onCompleted();
        } catch (RuntimeException e) {
            EntityErrors.fail(observer, e);
        }
    }

    @Override
    public void reconcileEntityScope(ReconcileEntityScopeRequest request,
            StreamObserver<ReconcileEntityScopeResponse> observer) {
        try {
            HookChain.refuseReentry("ReconcileEntityScope");
            observer.onNext(reconciles.scope(request));
            observer.onCompleted();
        } catch (RuntimeException e) {
            EntityErrors.fail(observer, e);
        }
    }

    @Override
    public void getLineage(GetLineageRequest request, StreamObserver<GetLineageResponse> observer) {
        try {
            observer.onNext(lineage.walk(request));
            observer.onCompleted();
        } catch (RuntimeException e) {
            EntityErrors.fail(observer, e);
        }
    }

    @Override
    public void mapEntity(MapEntityRequest request, StreamObserver<MapEntityResponse> observer) {
        try {
            HookChain.refuseReentry("MapEntity");
            transforms.map(request, observer);
            observer.onCompleted();
        } catch (RuntimeException e) {
            EntityErrors.fail(observer, e);
        }
    }

    @Override
    public void projectEntity(ProjectEntityRequest request, StreamObserver<ProjectEntityResponse> observer) {
        try {
            HookChain.refuseReentry("ProjectEntity");
            transforms.project(request, observer);
            observer.onCompleted();
        } catch (RuntimeException e) {
            EntityErrors.fail(observer, e);
        }
    }

    @Override
    public void writeEntity(WriteEntityRequest request, StreamObserver<WriteEntityResponse> observer) {
        try {
            HookChain.refuseReentry("WriteEntity");
            observer.onNext(writes.write(request));
            observer.onCompleted();
        } catch (RuntimeException e) {
            EntityErrors.fail(observer, e);
        }
    }

    @Override
    public void invokeEntityAction(InvokeEntityActionRequest request,
            StreamObserver<InvokeEntityActionResponse> observer) {
        try {
            HookChain.refuseReentry("InvokeEntityAction");
            customActions.invoke(request, observer);
            observer.onCompleted();
        } catch (RuntimeException e) {
            EntityErrors.fail(observer, e);
        }
    }

    @Override
    public void listSinkBindingStates(ListSinkBindingStatesRequest request,
            StreamObserver<ListSinkBindingStatesResponse> observer) {
        try {
            observer.onNext(BindingStatePages.page(SinkBindings.all(catalog), deliveries::state, request));
            observer.onCompleted();
        } catch (RuntimeException e) {
            EntityErrors.fail(observer, e);
        }
    }

    /**
     * Refuses a ref that names another connector or connection than the one resolved.
     *
     * @param ref the ref the caller sent
     * @param connection the connection resolved for the call
     * @param field the request field, for the message
     */
    static void sameConnection(EntityRef ref, Connectors.Resolved connection, String field) {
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
