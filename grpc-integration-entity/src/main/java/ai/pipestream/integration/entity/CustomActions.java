package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.CustomAction;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.InvokeActionRequest;
import ai.pipestream.integration.v1.InvokeActionResponse;
import ai.pipestream.integration.v1.InvokeEntityActionRequest;
import ai.pipestream.integration.v1.InvokeEntityActionResponse;
import com.google.protobuf.Any;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;

/**
 * Runs {@code InvokeEntityAction}: PRE hooks on CUSTOM, then the connector's
 * {@code InvokeAction}. Every receipt is stored on the ledger before it is
 * passed on, and every change is recorded and passed on as recorded, then
 * followed by the outcomes and derived changes of the POST hooks run on it.
 */
final class CustomActions {

    /** Reason of an action the connector does not declare. */
    static final String ACTION_UNSUPPORTED = "ACTION_UNSUPPORTED";

    private final Connectors connectors;
    private final PreHooks hooks;
    private final PostHooks postHooks;
    private final EntityRecorder recorder;

    /**
     * Creates the runner.
     *
     * @param connectors resolves the saved connections
     * @param hooks runs the PRE hooks
     * @param postHooks runs the POST hooks on each recorded change
     * @param recorder records receipts and changes on the ledger
     */
    CustomActions(Connectors connectors, PreHooks hooks, PostHooks postHooks, EntityRecorder recorder) {
        this.connectors = connectors;
        this.hooks = hooks;
        this.postHooks = postHooks;
        this.recorder = recorder;
    }

    /**
     * Runs one custom action and streams its frames.
     *
     * @param request the action, its subject and its request
     * @param observer the call; completed by the caller
     */
    void invoke(InvokeEntityActionRequest request, StreamObserver<InvokeEntityActionResponse> observer) {
        String connectionId = switch (request.getSubjectCase()) {
            case REF -> request.getRef().getConnectionId();
            case CONNECTION_ID -> request.getConnectionId();
            default -> throw EntityErrors.invalid("set ref or connection_id");
        };
        Connectors.Resolved connection = connectors.saved(connectionId);
        CustomAction action = declared(connection, request);
        hooks.run(new PreHooks.Call(Action.ACTION_CUSTOM, connection.connectorId(), connectionId,
                request.hasRef() ? Set.of(request.getRef().getKind()) : Set.of(), action.getCustomActionId(), request),
                outcome -> observer.onNext(InvokeEntityActionResponse.newBuilder().setHook(outcome).build()));
        String runId = "action-" + UUID.randomUUID();
        InvokeActionRequest.Builder invoke = InvokeActionRequest.newBuilder().setConnection(connection.context())
                .setCustomActionId(action.getCustomActionId()).setRunId(runId)
                .setIdempotencyKey(request.getIdempotencyKey().isEmpty()
                        ? UUID.randomUUID().toString() : request.getIdempotencyKey());
        if (request.hasRef()) {
            invoke.setTarget(request.getRef());
        }
        if (request.hasRequest()) {
            invoke.setRequest(request.getRequest());
        }
        EntityRecorder.Source source = new EntityRecorder.Source(connection.registration(), connectionId, runId,
                Any.getDefaultInstance());
        Iterator<InvokeActionResponse> frames = connection.connector().invokeAction(invoke.build());
        PostHooks.Trigger trigger = new PostHooks.Trigger(Action.ACTION_CUSTOM, request);
        PostHooks.Results results = new PostHooks.Results(
                outcome -> observer.onNext(InvokeEntityActionResponse.newBuilder().setHook(outcome).build()),
                derived -> observer.onNext(InvokeEntityActionResponse.newBuilder().setChange(derived).build()));
        while (frames.hasNext()) {
            pass(source, frames.next(), observer, recorded -> postHooks.run(trigger, source, recorded, results));
        }
    }

    /** Stores, records and passes on one frame of the connector, then runs the hooks on each recorded change. */
    private void pass(EntityRecorder.Source source, InvokeActionResponse frame,
            StreamObserver<InvokeEntityActionResponse> observer, Consumer<EntityRecorder.Recorded> hooked) {
        switch (frame.getOutputCase()) {
            case RESULT -> observer.onNext(InvokeEntityActionResponse.newBuilder().setResult(frame.getResult()).build());
            case RECEIPT -> {
                recorder.receipt(source, frame.getReceipt());
                observer.onNext(InvokeEntityActionResponse.newBuilder().setReceipt(frame.getReceipt()).build());
            }
            case CHANGE -> {
                List<EntityRecorder.Recorded> recorded;
                try {
                    recorded = recorder.record(source, frame.getChange());
                } catch (EntityRecorder.RefusedEntity e) {
                    throw Status.INTERNAL.withDescription("connector " + source.registration().getConnector()
                            .getConnectorId() + " answered an entity the core refuses: "
                            + e.getMessage()).asRuntimeException();
                }
                for (EntityRecorder.Recorded one : recorded) {
                    observer.onNext(InvokeEntityActionResponse.newBuilder().setChange(one.change()).build());
                    hooked.accept(one);
                }
            }
            default -> throw Status.INTERNAL.withDescription("connector " + source.registration().getConnector()
                    .getConnectorId() + " answered a frame with no output").asRuntimeException();
        }
    }

    /** The connector's declaration of the asked action, checked against the subject and the request. */
    private static CustomAction declared(Connectors.Resolved connection, InvokeEntityActionRequest request) {
        CustomAction action = connection.registration().getConnector().getCustomActionsList().stream()
                .filter(declared -> declared.getCustomActionId().equals(request.getCustomActionId()))
                .findFirst()
                .orElseThrow(() -> EntityErrors.reasoned(Status.Code.UNIMPLEMENTED, ACTION_UNSUPPORTED, "connector "
                        + connection.connectorId() + " has no custom action " + request.getCustomActionId(),
                        Map.of()));
        if (request.hasRef()) {
            EntityRef ref = request.getRef();
            EntityGrpcService.sameConnection(ref, connection, "ref");
            if (!action.getKindsList().contains(ref.getKind())) {
                throw EntityErrors.invalid("custom action " + action.getCustomActionId() + " does not run on kind "
                        + ref.getKind());
            }
        } else if (action.getKindsCount() > 0) {
            throw EntityErrors.invalid("custom action " + action.getCustomActionId() + " runs on an entity: set ref");
        }
        String sent = Fingerprints.typeName(request.getRequest().getTypeUrl());
        if (request.hasRequest() && !sent.equals(action.getRequestType())) {
            throw EntityErrors.invalid("custom action " + action.getCustomActionId() + " takes "
                    + (action.getRequestType().isEmpty() ? "no request" : action.getRequestType()) + ", not " + sent);
        }
        return action;
    }
}
