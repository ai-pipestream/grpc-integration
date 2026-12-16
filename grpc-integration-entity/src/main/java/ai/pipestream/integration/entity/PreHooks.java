package ai.pipestream.integration.entity;

import ai.pipestream.integration.catalog.Catalog;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.HookFailurePolicy;
import ai.pipestream.integration.v1.HookOutcome;
import ai.pipestream.integration.v1.HookPhase;
import ai.pipestream.integration.v1.HookRegistration;
import ai.pipestream.integration.v1.HookResult;
import ai.pipestream.integration.v1.HookServiceGrpc;
import ai.pipestream.integration.v1.InvokeRequest;
import ai.pipestream.integration.v1.InvokeResponse;
import ai.pipestream.integration.v1.ListHooksRequest;
import ai.pipestream.integration.v1.ListHooksResponse;
import com.google.protobuf.Any;
import com.google.protobuf.Message;
import io.grpc.Context;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Runs the PRE hooks registered around an action, in run order. A veto
 * aborts the action; a hook that fails or times out aborts it unless its
 * failure policy is CONTINUE.
 */
final class PreHooks {

    /**
     * The action the hooks run before.
     *
     * @param action the action
     * @param connectorId the connector it runs against
     * @param connectionId the connection it runs under
     * @param kinds the kinds it acts on; empty when it names none
     * @param customActionId the custom action, for CUSTOM; empty otherwise
     * @param request the facade request that started it
     */
    record Call(Action action, String connectorId, String connectionId, Set<String> kinds, String customActionId,
            Message request) {
    }

    private final Catalog catalog;
    private final Function<String, ManagedChannel> channels;
    private final Duration defaultTimeout;

    /**
     * Creates the runner.
     *
     * @param catalog where the hooks are registered
     * @param channels gives the channel to a hook's endpoint
     * @param defaultTimeout the deadline of a hook that names none
     */
    PreHooks(Catalog catalog, Function<String, ManagedChannel> channels, Duration defaultTimeout) {
        this.catalog = catalog;
        this.channels = channels;
        this.defaultTimeout = defaultTimeout;
    }

    /**
     * Runs every PRE hook registered for the call.
     *
     * @param call the action
     * @param outcomes takes the outcome of each hook as it ends
     * @throws StatusRuntimeException FAILED_PRECONDITION / HOOK_VETOED or HOOK_FAILED when a hook stops the action
     */
    void run(Call call, Consumer<HookOutcome> outcomes) {
        String runId = UUID.randomUUID().toString();
        for (HookRegistration hook : registered(catalog, call.connectorId(), call.action(),
                hook -> applies(hook, call))) {
            HookOutcome outcome = invoke(hook, call, runId);
            outcomes.accept(outcome);
            if (outcome.getResult() == HookResult.HOOK_RESULT_VETOED) {
                throw EntityErrors.reasoned(Status.Code.FAILED_PRECONDITION, EntityErrors.HOOK_VETOED,
                        "hook " + hook.getHookId() + " vetoed the action: " + outcome.getErrorMessage(),
                        Map.of("hook_id", hook.getHookId()));
            }
            if (outcome.getResult() != HookResult.HOOK_RESULT_COMPLETED
                    && hook.getFailurePolicy() != HookFailurePolicy.HOOK_FAILURE_POLICY_CONTINUE) {
                throw EntityErrors.reasoned(Status.Code.FAILED_PRECONDITION, EntityErrors.HOOK_FAILED,
                        "hook " + hook.getHookId() + " failed: " + outcome.getErrorMessage(),
                        Map.of("hook_id", hook.getHookId()));
            }
        }
    }

    /**
     * The hooks registered on an action of a connector that pass a test, in run order.
     *
     * @param catalog where the hooks are registered
     * @param connectorId the connector
     * @param action the action
     * @param test which of them to keep
     * @return the hooks
     */
    static List<HookRegistration> registered(Catalog catalog, String connectorId, Action action,
            Predicate<HookRegistration> test) {
        List<HookRegistration> hooks = new ArrayList<>();
        String page = "";
        do {
            ListHooksResponse listed = catalog.listHooks(ListHooksRequest.newBuilder()
                    .setConnectorId(connectorId).setAction(action).setPageToken(page).build());
            for (HookRegistration hook : listed.getHooksList()) {
                if (test.test(hook)) {
                    hooks.add(hook);
                }
            }
            page = listed.getNextPageToken();
        } while (!page.isEmpty());
        return hooks;
    }

    /**
     * The deadline of one invocation of a hook.
     *
     * @param hook the hook
     * @param defaultTimeout the deadline of a hook that names none
     * @return the hook's timeout, or the default
     */
    static Duration timeout(HookRegistration hook, Duration defaultTimeout) {
        return hook.hasTimeout() ? Duration.ofSeconds(hook.getTimeout().getSeconds(), hook.getTimeout().getNanos())
                : defaultTimeout;
    }

    private static boolean applies(HookRegistration hook, Call call) {
        return hook.getPhase() == HookPhase.HOOK_PHASE_PRE
                && (hook.getKindsCount() == 0 || call.kinds().isEmpty()
                        || hook.getKindsList().stream().anyMatch(call.kinds()::contains))
                && (hook.getCustomActionId().isEmpty() || hook.getCustomActionId().equals(call.customActionId()));
    }

    private HookOutcome invoke(HookRegistration hook, Call call, String runId) {
        HookOutcome.Builder outcome = HookOutcome.newBuilder().setHookId(hook.getHookId())
                .setPhase(HookPhase.HOOK_PHASE_PRE);
        Duration timeout = timeout(hook, defaultTimeout);
        InvokeRequest request = InvokeRequest.newBuilder().setHookId(hook.getHookId()).setAction(call.action())
                .setPhase(HookPhase.HOOK_PHASE_PRE).setConnectorId(call.connectorId())
                .setConnectionId(call.connectionId()).setRunId(runId).setActionRequest(Any.pack(call.request()))
                .setChainToken(UUID.randomUUID().toString()).build();
        Context.CancellableContext scope = Context.current().withCancellation();
        try {
            return scope.call(() -> read(hook, request, timeout, outcome));
        } catch (StatusRuntimeException e) {
            boolean late = e.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED;
            return outcome.setResult(late ? HookResult.HOOK_RESULT_TIMED_OUT : HookResult.HOOK_RESULT_FAILED)
                    .setErrorMessage(late ? "no answer within " + timeout : e.getStatus().toString()).build();
        } catch (Exception e) {
            throw new IllegalStateException("hook " + hook.getHookId() + " could not be called", e);
        } finally {
            scope.cancel(null);
        }
    }

    /** Reads the hook's stream up to its terminal frame; the caller cancels what is left. */
    private HookOutcome read(HookRegistration hook, InvokeRequest request, Duration timeout,
            HookOutcome.Builder outcome) {
        Iterator<InvokeResponse> frames = HookServiceGrpc.newBlockingStub(channels.apply(hook.getEndpoint()))
                .withDeadlineAfter(timeout.toNanos(), TimeUnit.NANOSECONDS).invoke(request);
        if (!frames.hasNext()) {
            return outcome.setResult(HookResult.HOOK_RESULT_FAILED)
                    .setErrorMessage("the hook ended its stream without completed or veto").build();
        }
        InvokeResponse frame = frames.next();
        return switch (frame.getOutputCase()) {
            case VETO -> outcome.setResult(HookResult.HOOK_RESULT_VETOED)
                    .setErrorMessage(frame.getVeto().getReason()).build();
            case COMPLETED -> outcome.setResult(HookResult.HOOK_RESULT_COMPLETED).build();
            default -> outcome.setResult(HookResult.HOOK_RESULT_FAILED).setErrorMessage("a PRE hook sent "
                    + frame.getOutputCase() + "; it may send only veto or completed").build();
        };
    }
}
