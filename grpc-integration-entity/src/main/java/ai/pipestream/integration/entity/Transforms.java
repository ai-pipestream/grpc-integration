package ai.pipestream.integration.entity;

import ai.pipestream.integration.catalog.Catalog;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityAccess;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.GetTransformRequest;
import ai.pipestream.integration.v1.HookOutcome;
import ai.pipestream.integration.v1.Lineage;
import ai.pipestream.integration.v1.MapEntityRequest;
import ai.pipestream.integration.v1.MapEntityResponse;
import ai.pipestream.integration.v1.ProducerKind;
import ai.pipestream.integration.v1.ProjectEntityRequest;
import ai.pipestream.integration.v1.ProjectEntityResponse;
import ai.pipestream.integration.v1.SourceGuard;
import ai.pipestream.integration.v1.Transform;
import ai.pipestream.integration.v1.TransformCompleted;
import ai.pipestream.integration.v1.TransformInput;
import com.google.protobuf.Any;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.StreamObserver;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Runs {@code MapEntity} and {@code ProjectEntity}: a stored transform, or
 * an inline definition compiled as {@code PutTransform} would compile it, is
 * applied to the envelope of one recorded revision or to an inline envelope,
 * after the PRE hooks registered on MAP or PROJECT. Every output is a
 * derived entity under the transform's id and the input's connection, with
 * its lineage, the access of the input, its fingerprint and the revision the
 * lineage gives it. Every output is built before any is recorded, so an
 * input the transform fails on records nothing. A recording call writes the
 * outputs under a guard on the input's row and then deletes the transform's
 * earlier outputs of that entity which it did not emit again; a dry run
 * stores nothing.
 */
final class Transforms {

    private static final String TYPE_URL_PREFIX = "type.googleapis.com/";

    /**
     * The definition a call applies.
     *
     * @param transform the stored transform, or the inline definition with no id
     * @param compiled the definition, compiled
     * @param schemaFingerprint the descriptor set the output payload type comes from
     */
    private record Definition(Transform transform, CompiledTransform compiled, String schemaFingerprint) {

        /** True for a stored transform. */
        boolean stored() {
            return !transform.getTransformId().isEmpty();
        }

        /** What Lineage.producer_version names: the stored fingerprint, or the one a put would assign. */
        String fingerprint() {
            return stored() ? transform.getFingerprint() : Catalog.transformFingerprint(transform);
        }
    }

    /**
     * One call.
     *
     * @param action MAP or PROJECT
     * @param request the facade request
     * @param input what to transform
     * @param record true to record the outputs
     * @param definition what to apply
     */
    private record Call(Action action, Message request, TransformInput input, boolean record,
            Definition definition) {
    }

    /**
     * Where the frames of a call go.
     *
     * @param change takes each derived change
     * @param hook takes each hook outcome
     * @param completed takes the terminal frame
     */
    private record Frames(Consumer<Change> change, Consumer<HookOutcome> hook,
            Consumer<TransformCompleted> completed) {
    }

    private final Catalog catalog;
    private final PreHooks hooks;
    private final EntityRecorder recorder;
    private final TransformInputs inputs;
    private final Supersedes supersedes;
    private final CelTransformCompiler compiler = new CelTransformCompiler();

    /**
     * Creates the runner.
     *
     * @param catalog holds the transforms and the types they compile against
     * @param hooks runs the PRE hooks
     * @param recorder records the outputs
     * @param inputs reads the envelope of a recorded revision
     * @param supersedes deletes the outputs a run did not emit again
     */
    Transforms(Catalog catalog, PreHooks hooks, EntityRecorder recorder, TransformInputs inputs,
            Supersedes supersedes) {
        this.catalog = catalog;
        this.hooks = hooks;
        this.recorder = recorder;
        this.inputs = inputs;
        this.supersedes = supersedes;
    }

    /**
     * Maps one entity and streams the derived changes; the caller completes the call.
     *
     * @param request the input, the mapping and whether to record
     * @param observer the call
     * @throws StatusRuntimeException INVALID_ARGUMENT for a request that names no input or mapping,
     *     records an inline input or definition, names a transform that holds no mapping, an inline
     *     mapping that does not compile, or an input of another payload type than the mapping
     *     accepts; NOT_FOUND for an unknown transform, connection, entity or revision;
     *     FAILED_PRECONDITION when a type of the definition is not registered, a stored mapping no
     *     longer compiles, the mapping fails on the input, the envelope cannot be read
     *     (CONTENT_UNAVAILABLE), a PRE hook stops the call, an output's revision is recorded with
     *     another fingerprint (REVISION_CONFLICT) or an output's row is live and derived from
     *     another entity (LINEAGE_CONFLICT)
     */
    void map(MapEntityRequest request, StreamObserver<MapEntityResponse> observer) {
        Definition definition = switch (request.getMappingCase()) {
            case TRANSFORM_ID -> stored(request.getTransformId(), Transform.DefinitionCase.MAPPING, "MapEntity");
            case INLINE -> inline(Transform.newBuilder().setMapping(request.getInline()).build());
            default -> throw EntityErrors.invalid("set transform_id or inline");
        };
        run(new Call(Action.ACTION_MAP, request, request.getInput(), request.getRecord(), definition), new Frames(
                change -> observer.onNext(MapEntityResponse.newBuilder().setChange(change).build()),
                outcome -> observer.onNext(MapEntityResponse.newBuilder().setHook(outcome).build()),
                completed -> observer.onNext(MapEntityResponse.newBuilder().setCompleted(completed).build())));
    }

    /**
     * Projects one entity and streams the derived change; the caller completes the call.
     *
     * @param request the input, the projection and whether to record
     * @param observer the call
     * @throws StatusRuntimeException as {@link #map}, for a projection
     */
    void project(ProjectEntityRequest request, StreamObserver<ProjectEntityResponse> observer) {
        Definition definition = switch (request.getProjectionCase()) {
            case TRANSFORM_ID -> stored(request.getTransformId(), Transform.DefinitionCase.PROJECTION,
                    "ProjectEntity");
            case INLINE -> inline(Transform.newBuilder().setProjection(request.getInline()).build());
            default -> throw EntityErrors.invalid("set transform_id or inline");
        };
        run(new Call(Action.ACTION_PROJECT, request, request.getInput(), request.getRecord(), definition),
                new Frames(
                        change -> observer.onNext(ProjectEntityResponse.newBuilder().setChange(change).build()),
                        outcome -> observer.onNext(ProjectEntityResponse.newBuilder().setHook(outcome).build()),
                        completed -> observer.onNext(ProjectEntityResponse.newBuilder().setCompleted(completed)
                                .build())));
    }

    /** Reads a stored transform and compiles it against the types registered now. */
    private Definition stored(String transformId, Transform.DefinitionCase wanted, String rpc) {
        Transform transform = catalog.getTransform(GetTransformRequest.newBuilder().setTransformId(transformId)
                .build()).getTransform();
        if (transform.getDefinitionCase() != wanted) {
            throw EntityErrors.invalid("transform " + transformId + " holds a "
                    + (wanted == Transform.DefinitionCase.MAPPING ? "projection" : "mapping") + ", and " + rpc
                    + " applies a " + (wanted == Transform.DefinitionCase.MAPPING ? "mapping" : "projection"));
        }
        CompiledTransform compiled;
        try {
            compiled = catalog.compileTransform(transform, compiler::compiled);
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() != Status.Code.INVALID_ARGUMENT) {
                throw e;
            }
            throw Status.FAILED_PRECONDITION.withDescription("transform " + transformId
                    + " no longer compiles against the registered types: " + e.getStatus().getDescription())
                    .withCause(e).asRuntimeException();
        }
        return new Definition(transform, compiled, catalog.outputSchemaFingerprint(transform));
    }

    private Definition inline(Transform transform) {
        return new Definition(transform, catalog.compileTransform(transform, compiler::compiled),
                catalog.outputSchemaFingerprint(transform));
    }

    private void run(Call call, Frames frames) {
        TransformInput input = call.input();
        if (input.getSourceCase() == TransformInput.SourceCase.SOURCE_NOT_SET) {
            throw EntityErrors.invalid("input: set revision or entity");
        }
        if (call.record() && !(input.hasRevision() && call.definition().stored())) {
            throw EntityErrors.invalid("record needs a recorded input (input.revision) and a stored transform"
                    + " (transform_id); an inline entity or definition is for a dry run");
        }
        CompiledTransform compiled = call.definition().compiled();
        TransformInputs.Found found = input.hasRevision() ? inputs.find(input.getRevision()) : null;
        EntityRef subject = found == null ? subject(input.getEntity()) : found.row().getRef();
        hooks.run(new PreHooks.Call(call.action(), subject.getConnectorId(), subject.getConnectionId(),
                Set.of(subject.getKind()), "", call.request()), frames.hook());
        Entity envelope = found == null ? input.getEntity() : inputs.envelope(found);
        String payloadType = Fingerprints.typeName(envelope.getPayload().getTypeUrl());
        if (!payloadType.equals(compiled.sourceType().getFullName())) {
            throw EntityErrors.invalid("the input carries a " + payloadType + ", and the "
                    + (call.action() == Action.ACTION_MAP ? "mapping" : "projection") + " accepts a "
                    + compiled.sourceType().getFullName());
        }
        if (envelope.getRevisionId().isEmpty()) {
            envelope = envelope.toBuilder().setRevisionId(Fingerprints.entity(envelope,
                    only(compiled.sourceType()))).build();
        }
        List<CompiledTransform.Output> outputs;
        try {
            outputs = compiled.apply(envelope);
        } catch (TransformFailure e) {
            throw Status.FAILED_PRECONDITION.withDescription((call.definition().stored()
                    ? "transform " + call.definition().transform().getTransformId() : "the inline definition")
                    + " failed on " + subject.getKind() + " " + subject.getNativeId() + ": " + e.getMessage())
                    .withCause(e).asRuntimeException();
        }
        String runId = (call.action() == Action.ACTION_MAP ? "map-" : "project-") + UUID.randomUUID();
        Lineage lineage = lineage(call, subject, envelope);
        List<Change> changes = changes(call.definition(), envelope, lineage, outputs, runId);
        int superseded = 0;
        if (call.record()) {
            superseded = record(runId, found.guard(), lineage, changes, frames.change());
        } else {
            changes.forEach(frames.change());
        }
        frames.completed().accept(TransformCompleted.newBuilder().setInputs(1).setOutputs(outputs.size())
                .setSuperseded(superseded).build());
    }

    /** Checks an inline envelope and gives the entity it is of. */
    private static EntityRef subject(Entity entity) {
        EntityRef ref = entity.getRef();
        if (ref.getConnectorId().isEmpty() || ref.getKind().isEmpty() || ref.getNativeId().isEmpty()) {
            throw EntityErrors.invalid("input.entity.ref needs a connector_id, a kind and a native_id");
        }
        if (!entity.hasPayload()) {
            throw EntityErrors.invalid("input.entity needs its payload");
        }
        return ref;
    }

    /** The lineage of every output of a call: the input revision, the definition, now. */
    private static Lineage lineage(Call call, EntityRef subject, Entity envelope) {
        boolean mapping = call.action() == Action.ACTION_MAP;
        return Lineage.newBuilder()
                .addDerivedFrom(EntityRevision.newBuilder().setRef(subject).setRevisionId(envelope.getRevisionId()))
                .setProducedBy(call.action())
                .setProducerKind(mapping ? ProducerKind.PRODUCER_KIND_MAPPING : ProducerKind.PRODUCER_KIND_PROJECTION)
                .setProducerId(call.definition().transform().getTransformId())
                .setProducerVersion(call.definition().fingerprint())
                .setProducedAt(now()).setDepth(envelope.getLineage().getDepth() + 1).build();
    }

    /** The derived change of every output, complete as it is recorded. */
    private static List<Change> changes(Definition definition, Entity envelope, Lineage lineage,
            List<CompiledTransform.Output> outputs, String runId) {
        CompiledTransform compiled = definition.compiled();
        Timestamp now = lineage.getProducedAt();
        String revisionId = Fingerprints.derivedRevision(lineage, "");
        Function<String, Descriptor> types = only(compiled.outputType());
        List<Change> changes = new ArrayList<>();
        for (CompiledTransform.Output output : outputs) {
            Entity.Builder entity = Entity.newBuilder()
                    .setRef(EntityRef.newBuilder().setConnectorId(definition.transform().getTransformId())
                            .setConnectionId(lineage.getDerivedFrom(0).getRef().getConnectionId())
                            .setKind(compiled.outputKind().getKind()).setNativeId(output.nativeId()))
                    .setRevisionId(revisionId).setSchemaFingerprint(definition.schemaFingerprint())
                    .setObservedAt(now).setLineage(lineage)
                    .setPayload(Any.newBuilder().setTypeUrl(TYPE_URL_PREFIX + compiled.outputType().getFullName())
                            .setValue(output.payload().toByteString()));
            if (envelope.hasAccess()) {
                entity.setAccess(envelope.getAccess().getAllOfCount() > 0 ? envelope.getAccess()
                        : EntityAccess.newBuilder().addAllOf(envelope.getAccess()).build());
            }
            entity.setFingerprint(Fingerprints.entity(entity.build(), types));
            changes.add(Change.newBuilder().setChangeId(runId + "/" + (changes.size() + 1))
                    .setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT).setEntity(entity)
                    .setSource(ChangeSource.CHANGE_SOURCE_DERIVED).setOccurredAt(now).build());
        }
        return changes;
    }

    /**
     * Records the outputs under the guard and applies the supersede rule while the input is still
     * the row's current revision.
     *
     * @return how many earlier outputs were tombstoned
     */
    private int record(String runId, SourceGuard guard, Lineage lineage, List<Change> changes,
            Consumer<Change> recorded) {
        Set<String> emitted = new HashSet<>();
        boolean stale = false;
        for (Change change : changes) {
            EntityRecorder.Recorded row;
            try {
                row = recorder.derived(runId, change, guard);
            } catch (EntityRecorder.RefusedEntity e) {
                throw StatusProto.toStatusRuntimeException(e.error().getStatus());
            }
            emitted.add(row.row().getAssetId());
            stale |= row.staleSource();
            recorded.accept(row.change());
        }
        if (stale || !supersedes.current(guard)) {
            return 0;
        }
        return supersedes.run(runId, lineage, emitted, recorded);
    }

    /** Resolves the one type a payload is of. */
    private static Function<String, Descriptor> only(Descriptor type) {
        return name -> name.equals(type.getFullName()) ? type : null;
    }

    private static Timestamp now() {
        Instant now = Instant.now();
        return Timestamp.newBuilder().setSeconds(now.getEpochSecond()).setNanos(now.getNano()).build();
    }
}
