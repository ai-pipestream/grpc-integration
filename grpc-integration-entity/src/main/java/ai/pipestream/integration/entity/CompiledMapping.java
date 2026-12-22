package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.Mapping;
import ai.pipestream.integration.v1.MappingRule;
import ai.pipestream.server.TextScan;
import ai.protomolt.proto.cel.CelEnvironmentFactory;
import ai.protomolt.proto.cel.CelEvaluationException;
import ai.protomolt.proto.cel.CelEvaluator;
import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.mapper.MappingException;
import ai.protomolt.proto.mapper.ProtoFieldMapper;
import ai.protomolt.proto.mapper.ProtoFieldMapperImpl;
import ai.protomolt.proto.mapper.TextMappingRule;
import ai.protomolt.proto.mapper.TextRuleParser;
import ai.protomolt.proto.mapper.cel.CelMappingRule;
import ai.protomolt.proto.mapper.cel.CelProtoMapper;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Struct;
import dev.cel.common.CelContainer;
import dev.cel.common.types.CelKind;
import dev.cel.common.types.CelType;
import dev.cel.common.types.ListType;
import dev.cel.common.types.SimpleType;
import dev.cel.extensions.CelExtensions;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * A {@code Mapping} compiled with protomolt's CEL mapper. {@code fan_out}
 * sees {@code source} (the unpacked payload) and {@code envelope} (the
 * source entity); one output is built per element it returns, or exactly one
 * without it. Filters, selectors and {@code id} also see {@code target} (the
 * output built so far) and, with a fan_out, {@code item} (the element). A
 * rule with a selector writes its value to {@code target_path}; a rule
 * without one applies its text rules from the source to the output.
 * Expressions resolve message names in the package of the output type.
 */
final class CompiledMapping implements CompiledTransform {

    private static final String SOURCE = "source";
    private static final String TARGET = "target";
    private static final String ENVELOPE = "envelope";
    private static final String ITEM = "item";

    /** One rule: its filter, and either the selector rule the CEL mapper runs or the text rules. */
    private record Rule(String label, String filter, CelMappingRule selector, List<String> textRules) {
    }

    private final Mapping mapping;
    private final Descriptor source;
    private final Descriptor output;
    private final CelEvaluator inputs;
    private final CelEvaluator outputs;
    private final List<Rule> rules;
    private final ProtoFieldMapper fieldMapper;

    private CompiledMapping(Mapping mapping, Descriptor source, Descriptor output, CelEvaluator inputs,
            CelEvaluator outputs, List<Rule> rules) {
        this.mapping = mapping;
        this.source = source;
        this.output = output;
        this.inputs = inputs;
        this.outputs = outputs;
        this.rules = rules;
        DescriptorRegistry registry = DescriptorRegistry.create(false);
        registry.registerFile(source.getFile());
        registry.registerFile(output.getFile());
        this.fieldMapper = new ProtoFieldMapperImpl(registry);
    }

    /**
     * Compiles a mapping.
     *
     * @param mapping the definition
     * @param types gives a message type by full name; null when there is none
     * @return the compiled mapping
     * @throws IllegalArgumentException when an expression does not compile or is of the wrong type, a
     *     rule has neither a selector nor text rules, a text rule does not parse, or a target path
     *     names no field of the output type
     */
    static CompiledMapping compile(Mapping mapping, Function<String, Descriptor> types) {
        Descriptor source = CompiledTransform.type(types, mapping.getSourceType(), "source_type");
        Descriptor output = CompiledTransform.type(types, mapping.getOutputKind().getPayloadType(),
                "output_kind.payload_type");
        CelEvaluator inputs = evaluator(source, output, false, null);
        CelType item = null;
        if (!mapping.getFanOut().isEmpty()) {
            CelType list = checked(inputs, mapping.getFanOut(), "fan_out", CelKind.LIST);
            item = list instanceof ListType typed && typed.hasElemType() ? typed.elemType() : SimpleType.DYN;
        }
        CelEvaluator outputs = evaluator(source, output, true, item);
        if (mapping.getId().isEmpty()) {
            throw new IllegalArgumentException("id is required");
        }
        checked(outputs, mapping.getId(), "id", CelKind.STRING);
        List<Rule> rules = new ArrayList<>();
        for (int i = 0; i < mapping.getRulesCount(); i++) {
            rules.add(rule(mapping.getRules(i), "rule " + (i + 1), outputs, output));
        }
        return new CompiledMapping(mapping, source, output, inputs, outputs, List.copyOf(rules));
    }

    private static Rule rule(MappingRule rule, String label, CelEvaluator outputs, Descriptor output) {
        if (!rule.getFilter().isEmpty()) {
            checked(outputs, rule.getFilter(), label + " filter", CelKind.BOOL);
        }
        if (!rule.getSelector().isEmpty()) {
            if (rule.getTargetPath().isEmpty()) {
                throw new IllegalArgumentException(label + " has a selector and no target_path");
            }
            resolve(output, rule.getTargetPath(), label + " target_path");
            checked(outputs, rule.getSelector(), label + " selector", null);
            return new Rule(label + " (" + rule.getTargetPath() + ")", rule.getFilter(),
                    new CelMappingRule(rule.getFilter(), rule.getSelector(), rule.getTargetPath()), List.of());
        }
        if (rule.getTextRulesCount() == 0) {
            throw new IllegalArgumentException(label + " has neither a selector nor text_rules");
        }
        try {
            for (TextMappingRule text : new TextRuleParser().parse(rule.getTextRulesList())) {
                resolve(output, text.targetPath(), label + " text rule '" + text.originalRule() + "'");
            }
        } catch (MappingException e) {
            throw new IllegalArgumentException(label + ": " + e.getMessage(), e);
        }
        return new Rule(label, rule.getFilter(), null, List.copyOf(rule.getTextRulesList()));
    }

    /** A CEL environment over the source and output types, with the variables an expression may read. */
    private static CelEvaluator evaluator(Descriptor source, Descriptor output, boolean target, CelType item) {
        CelEnvironmentFactory environment = CelEnvironmentFactory.builder()
                .addMessageVar(SOURCE, source)
                .addMessageVar(ENVELOPE, Entity.getDescriptor());
        source.getFile().getMessageTypes().forEach(environment::addMessageType);
        output.getFile().getMessageTypes().forEach(environment::addMessageType);
        if (target) {
            environment.addMessageVar(TARGET, output);
        }
        if (item != null) {
            environment.addVar(ITEM, item);
        }
        return new CelEvaluator(environment.advisoryBuilder()
                .setContainer(CelContainer.ofName(output.getFile().getPackage()))
                .addCompilerLibraries(CelExtensions.bindings(), CelExtensions.lists())
                .addRuntimeLibraries(CelExtensions.lists())
                .build());
    }

    /**
     * Compiles an expression and checks the kind of its result.
     *
     * @param kind the kind the result must be of when it is typed; null for any
     * @return the checked result type
     */
    private static CelType checked(CelEvaluator evaluator, String expression, String label, CelKind kind) {
        CelType type;
        try {
            type = evaluator.resultType(expression);
        } catch (CelEvaluationException e) {
            throw new IllegalArgumentException(label + " does not compile: " + e.getMessage(), e);
        }
        CelKind got = type.kind();
        if (kind != null && got != kind && !got.isDyn() && !got.isTypeParam() && got != CelKind.ANY) {
            throw new IllegalArgumentException(label + " must be a " + kind.name().toLowerCase(Locale.ROOT)
                    + " expression, and it is a " + type.name());
        }
        return type;
    }

    /**
     * Checks that a dotted path names a field of a message type, as the mapper walks it: through
     * singular message fields, and freely below a {@code google.protobuf.Struct}.
     */
    private static void resolve(Descriptor type, String path, String label) {
        Descriptor current = type;
        List<String> parts = TextScan.splitLiteral(path.trim(), ".");
        for (int i = 0; i < parts.size(); i++) {
            if (current.getFullName().equals(Struct.getDescriptor().getFullName())) {
                return;
            }
            FieldDescriptor field = current.findFieldByName(parts.get(i));
            if (field == null) {
                throw new IllegalArgumentException(label + " " + path + ": " + current.getFullName()
                        + " has no field " + parts.get(i));
            }
            if (i == parts.size() - 1) {
                return;
            }
            if (field.isRepeated() || field.getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
                throw new IllegalArgumentException(label + " " + path + ": " + field.getFullName()
                        + " is not a singular message field");
            }
            current = field.getMessageType();
        }
    }

    @Override
    public Descriptor sourceType() {
        return source;
    }

    @Override
    public Descriptor outputType() {
        return output;
    }

    @Override
    public EntityKind outputKind() {
        return mapping.getOutputKind();
    }

    @Override
    public List<Output> apply(Entity envelope) {
        DynamicMessage payload = CompiledTransform.payload(envelope, source);
        Map<String, Object> read = Map.of(SOURCE, payload, ENVELOPE, envelope);
        boolean fanned = !mapping.getFanOut().isEmpty();
        List<?> items = fanned ? items(read) : List.of(payload);
        List<Output> built = new ArrayList<>();
        Set<String> ids = new HashSet<>();
        for (int i = 0; i < items.size(); i++) {
            String label = fanned ? "output " + (i + 1) + ", " : "";
            Map<String, Object> bindings = new HashMap<>(read);
            if (fanned) {
                if (items.get(i) == null) {
                    throw new TransformFailure(label + "fan_out returned a null element", null);
                }
                bindings.put(ITEM, items.get(i));
            }
            DynamicMessage target = build(payload, bindings, label);
            bindings.put(TARGET, target);
            Object id = evaluate(outputs, mapping.getId(), bindings, label + "id");
            if (!(id instanceof String nativeId) || nativeId.isEmpty()) {
                throw new TransformFailure(label + "id must give a string that is not empty, and gave "
                        + (id instanceof String ? "an empty one" : id), null);
            }
            if (!ids.add(nativeId)) {
                throw new TransformFailure(label + "id gave native_id " + nativeId + ", which an earlier output"
                        + " of this input has", null);
            }
            built.add(new Output(nativeId, target));
        }
        return built;
    }

    private List<?> items(Map<String, Object> read) {
        Object value = evaluate(inputs, mapping.getFanOut(), read, "fan_out");
        if (value instanceof List<?> list) {
            return list;
        }
        throw new TransformFailure("fan_out must give a list, and gave " + value, null);
    }

    /** Builds one output: every rule in order, each seeing the output built so far. */
    private DynamicMessage build(DynamicMessage payload, Map<String, Object> bindings, String label) {
        DynamicMessage.Builder target = DynamicMessage.newBuilder(output);
        CelProtoMapper mapper = new CelProtoMapper(fieldMapper, outputs, TARGET, bindings);
        for (Rule rule : rules) {
            try {
                if (rule.selector() != null) {
                    mapper.tryMap(target, rule.selector());
                } else if (rule.filter().isEmpty() || passes(rule.filter(), target, bindings)) {
                    fieldMapper.map(payload, target, rule.textRules());
                }
            } catch (MappingException | RuntimeException e) {
                throw new TransformFailure(label + rule.label() + " failed: " + TransformFailure.detail(e), e);
            }
        }
        return target.build();
    }

    private boolean passes(String filter, DynamicMessage.Builder target, Map<String, Object> bindings) {
        Map<String, Object> seen = new HashMap<>(bindings);
        seen.put(TARGET, target.buildPartial());
        return outputs.evaluateBooleanOrFail(filter, seen);
    }

    private static Object evaluate(CelEvaluator evaluator, String expression, Map<String, Object> bindings,
            String label) {
        try {
            return evaluator.evaluateValue(expression, bindings);
        } catch (CelEvaluationException e) {
            throw new TransformFailure(label + " failed: " + TransformFailure.detail(e), e);
        }
    }
}
