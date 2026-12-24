package ai.pipestream.integration.catalog;

import ai.pipestream.integration.catalog.Schemas.Types;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ActionSupport;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.CustomAction;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.HookFailurePolicy;
import ai.pipestream.integration.v1.HookPhase;
import ai.pipestream.integration.v1.HookRegistration;
import ai.pipestream.integration.v1.SinkDescriptor;
import ai.pipestream.integration.v1.Transform;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Checks what producers describe and callers register against the rules of
 * the contract. Every check throws {@link IllegalArgumentException} with what
 * is wrong.
 */
final class Rules {

    private Rules() {
    }

    /**
     * Checks an id: not empty and without ':'.
     *
     * @param value the id
     * @param field the field that carries it
     * @return the id
     */
    static String id(String value, String field) {
        if (value.isEmpty()) {
            throw new IllegalArgumentException(field + " is required");
        }
        if (value.indexOf(':') >= 0) {
            throw new IllegalArgumentException(field + " must not contain ':'");
        }
        return value;
    }

    /**
     * Checks a connector descriptor: its id, that its descriptor set is
     * closed and holds every type it names, its kinds, custom actions and
     * declared hooks.
     *
     * @param connector the descriptor
     * @return the types of its descriptor set
     */
    static Types connector(ConnectorDescriptor connector) {
        id(connector.getConnectorId(), "connector_id");
        Types types = Schemas.types(connector.getTypes());
        held(types, connector.getSettingsType(), "settings_type");
        held(types, connector.getSecretsType(), "secrets_type");
        Set<String> kinds = new HashSet<>();
        for (EntityKind kind : connector.getKindsList()) {
            kind(kind, types, null);
            if (!kinds.add(kind.getKind())) {
                throw new IllegalArgumentException("kind " + kind.getKind() + " is declared twice");
            }
            for (ActionSupport action : kind.getActionsList()) {
                held(types, action.getOptionsType(), "options_type of kind " + kind.getKind());
            }
            held(types, kind.getCapabilities().getWriteType(), "write_type of kind " + kind.getKind());
            held(types, kind.getCapabilities().getCreateType(), "create_type of kind " + kind.getKind());
        }
        for (EntityKind kind : connector.getKindsList()) {
            declared(kinds, kind.getParentKindsList(), "parent_kinds of kind " + kind.getKind());
        }
        Set<String> actions = new HashSet<>();
        for (CustomAction action : connector.getCustomActionsList()) {
            String label = "custom action " + id(action.getCustomActionId(), "custom_action_id");
            if (!actions.add(action.getCustomActionId())) {
                throw new IllegalArgumentException(label + " is declared twice");
            }
            held(types, action.getRequestType(), "request_type of " + label);
            held(types, action.getResponseType(), "response_type of " + label);
            declared(kinds, action.getKindsList(), "kinds of " + label);
        }
        for (String event : connector.getEventTypesList()) {
            if (event.isEmpty()) {
                throw new IllegalArgumentException("event_types holds an empty name");
            }
            held(types, event, "event_types entry");
        }
        Set<String> hooks = new HashSet<>();
        for (HookRegistration hook : connector.getHooksList()) {
            hook(hook, types);
            if (!hooks.add(hook.getHookId())) {
                throw new IllegalArgumentException("hook " + hook.getHookId() + " is declared twice");
            }
        }
        return types;
    }

    /**
     * Checks a sink descriptor: its id and that its descriptor set is closed
     * and holds its settings and secrets types.
     *
     * @param sink the descriptor
     * @return the types of its descriptor set
     */
    static Types sink(SinkDescriptor sink) {
        id(sink.getSinkId(), "sink_id");
        Types types = Schemas.types(sink.getTypes());
        held(types, sink.getSettingsType(), "settings_type");
        held(types, sink.getSecretsType(), "secrets_type");
        return types;
    }

    /**
     * Checks a hook registration: its id, which phases its action accepts,
     * the fields only a PRE, a POST or a CUSTOM hook may set, and that each kind it
     * emits has its payload type in the hook's own descriptor set or in the
     * connector's.
     *
     * @param hook the registration; its endpoint is not checked
     * @param connector the types of the connector the hook belongs to, or
     *     null when that connector is not known
     * @return the types of the hook's own descriptor set
     */
    static Types hook(HookRegistration hook, Types connector) {
        String label = "hook " + id(hook.getHookId(), "hook_id");
        Action action = hook.getAction();
        HookPhase phase = hook.getPhase();
        if (phase != HookPhase.HOOK_PHASE_PRE && phase != HookPhase.HOOK_PHASE_POST) {
            throw new IllegalArgumentException(label + " needs a phase, PRE or POST");
        }
        switch (action) {
            case ACTION_UNSPECIFIED, UNRECOGNIZED -> throw new IllegalArgumentException(label + " needs an action");
            case ACTION_DESCRIBE, ACTION_PROBE -> throw new IllegalArgumentException(
                    label + ": " + name(action) + " accepts no hooks");
            case ACTION_WRITE, ACTION_WATCH, ACTION_CUSTOM -> {
                if (phase == HookPhase.HOOK_PHASE_POST) {
                    throw new IllegalArgumentException(label + ": " + name(action) + " accepts PRE hooks only");
                }
            }
            default -> {
            }
        }
        boolean post = phase == HookPhase.HOOK_PHASE_POST;
        if (!post && hook.getEmitsCount() > 0) {
            throw new IllegalArgumentException(label + ": only a POST hook emits kinds");
        }
        if (!post && hook.getContentKeyed()) {
            throw new IllegalArgumentException(label + ": only a POST hook is content_keyed");
        }
        if (!post && (hook.getBackfill() || hook.getMaxAttempts() != 0)) {
            throw new IllegalArgumentException(label + ": backfill and max_attempts go with a POST hook only");
        }
        if (hook.getMaxAttempts() < 0) {
            throw new IllegalArgumentException(label + ": max_attempts is negative");
        }
        if (!hook.getCustomActionId().isEmpty() && action != Action.ACTION_CUSTOM) {
            throw new IllegalArgumentException(label + ": custom_action_id goes with the CUSTOM action only");
        }
        if (hook.getFailurePolicy() == HookFailurePolicy.UNRECOGNIZED) {
            throw new IllegalArgumentException(label + " has an unknown failure_policy");
        }
        if (post && hook.getFailurePolicy() != HookFailurePolicy.HOOK_FAILURE_POLICY_UNSPECIFIED) {
            throw new IllegalArgumentException(label + ": failure_policy goes with a PRE hook only");
        }
        if (hook.hasTimeout() && (hook.getTimeout().getSeconds() < 0 || hook.getTimeout().getNanos() < 0
                || hook.getTimeout().getSeconds() == 0 && hook.getTimeout().getNanos() == 0)) {
            throw new IllegalArgumentException(label + ": timeout must be longer than zero");
        }
        if (hook.getKindsList().contains("")) {
            throw new IllegalArgumentException(label + ": kinds holds an empty name");
        }
        Types own = Schemas.types(hook.getTypes());
        Set<String> emitted = new HashSet<>();
        for (EntityKind kind : hook.getEmitsList()) {
            kind(kind, own, connector);
            if (!emitted.add(kind.getKind())) {
                throw new IllegalArgumentException(label + " emits kind " + kind.getKind() + " twice");
            }
        }
        return own;
    }

    /**
     * Checks the fields of a transform that need no registered types: its
     * id, that it holds a definition, and the required fields of that
     * definition.
     *
     * @param transform the transform
     * @return the types of the definition's own descriptor set
     */
    static Types transform(Transform transform) {
        id(transform.getTransformId(), "transform_id");
        return definition(transform);
    }

    /**
     * Checks the definition of a transform: that it holds one, and its
     * required fields.
     *
     * @param transform the transform
     * @return the types of the definition's own descriptor set
     */
    static Types definition(Transform transform) {
        return switch (transform.getDefinitionCase()) {
            case MAPPING -> {
                if (transform.getMapping().getId().isEmpty()) {
                    throw new IllegalArgumentException("mapping.id is required");
                }
                yield definition(transform.getMapping().getSourceType(), transform.getMapping().getOutputKind(),
                        Schemas.types(transform.getMapping().getTypes()));
            }
            case PROJECTION -> definition(transform.getProjection().getSourceType(),
                    transform.getProjection().getOutputKind(), Schemas.types(transform.getProjection().getTypes()));
            case DEFINITION_NOT_SET -> throw new IllegalArgumentException(
                    "a transform needs a mapping or a projection");
        };
    }

    /**
     * Lists what a refreshed connector descriptor breaks for what was stored
     * under the one before it.
     *
     * @param stored the descriptor held
     * @param storedTypes its types
     * @param next the descriptor that would replace it
     * @param nextTypes its types
     * @return one line per break; empty when the refresh is compatible
     */
    static List<String> breaks(ConnectorDescriptor stored, Types storedTypes, ConnectorDescriptor next,
            Types nextTypes) {
        List<String> breaks = new ArrayList<>();
        if (!stored.getSettingsType().equals(next.getSettingsType())) {
            breaks.add("settings_type changed from " + stored.getSettingsType() + " to " + next.getSettingsType());
        }
        if (!stored.getSecretsType().equals(next.getSecretsType())) {
            breaks.add("secrets_type changed from " + stored.getSecretsType() + " to " + next.getSecretsType());
        }
        for (EntityKind before : stored.getKindsList()) {
            EntityKind after = next.getKindsList().stream()
                    .filter(kind -> kind.getKind().equals(before.getKind())).findFirst().orElse(null);
            if (after == null) {
                breaks.add("kind " + before.getKind() + " is gone");
            } else if (!after.getPayloadType().equals(before.getPayloadType())) {
                breaks.add("kind " + before.getKind() + " changed its payload_type from " + before.getPayloadType()
                        + " to " + after.getPayloadType());
            }
        }
        breaks.addAll(Schemas.breaks(storedTypes, nextTypes));
        return breaks;
    }

    private static Types definition(String sourceType, EntityKind output, Types own) {
        if (sourceType.isEmpty()) {
            throw new IllegalArgumentException("source_type is required");
        }
        id(output.getKind(), "output_kind.kind");
        if (output.getPayloadType().isEmpty()) {
            throw new IllegalArgumentException("output_kind.payload_type is required");
        }
        return own;
    }

    private static void kind(EntityKind kind, Types own, Types fallback) {
        id(kind.getKind(), "kind");
        String type = kind.getPayloadType();
        if (type.isEmpty()) {
            throw new IllegalArgumentException("kind " + kind.getKind() + " needs a payload_type");
        }
        if (own.message(type) == null && (fallback == null || fallback.message(type) == null)) {
            throw new IllegalArgumentException(
                    "payload_type " + type + " of kind " + kind.getKind() + " is not in the descriptor set");
        }
    }

    private static void held(Types types, String type, String field) {
        if (!type.isEmpty() && types.message(type) == null) {
            throw new IllegalArgumentException(field + " " + type + " is not in the descriptor set");
        }
    }

    private static void declared(Set<String> kinds, List<String> named, String field) {
        for (String kind : named) {
            if (!kinds.contains(kind)) {
                throw new IllegalArgumentException(field + " names kind " + kind + ", which is not declared");
            }
        }
    }

    private static String name(Action action) {
        return action.name().substring("ACTION_".length()).toUpperCase(Locale.ROOT);
    }
}
