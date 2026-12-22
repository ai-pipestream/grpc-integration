package ai.pipestream.okf;

import ai.pipestream.integration.v1.Entity;
import ai.pipestream.okf.v1.OkfContent;
import ai.pipestream.okf.v1.OkfEntry;
import ai.pipestream.okf.v1.OkfKindMapping;
import ai.pipestream.okf.v1.OkfMapping;
import ai.pipestream.okf.v1.OkfRule;
import ai.protomolt.proto.cel.CelEnvironmentFactory;
import ai.protomolt.proto.cel.CelEvaluator;
import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.mapper.MappingException;
import ai.protomolt.proto.mapper.ProtoFieldMapper;
import ai.protomolt.proto.mapper.ProtoFieldMapperImpl;
import ai.protomolt.proto.mapper.cel.CelMappingRule;
import ai.protomolt.proto.mapper.cel.CelProtoMapper;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Timestamp;
import dev.cel.common.CelContainer;
import dev.cel.common.types.SimpleType;
import dev.cel.extensions.CelExtensions;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * A connector's OKF rules, compiled: maps the connector's entities to
 * {@link OkfEntry} values with protomolt's CEL proto mapper.
 */
public final class OkfRules {

    /** The variable each rule reads the entry built so far from. */
    static final String ENTRY = "entry";
    /** The variable holding the length and digest of the entity's content, for kinds that read it. */
    static final String CONTENT = "content";

    private record Kind(CelEvaluator evaluator, List<CelMappingRule> rules, Descriptor payload,
            boolean readsContent) {
    }

    private final OkfMapping mapping;
    private final Map<String, Kind> kinds;
    private final ProtoFieldMapper fieldMapper;

    private OkfRules(OkfMapping mapping, Map<String, Kind> kinds) {
        this.mapping = mapping;
        this.kinds = Map.copyOf(kinds);
        DescriptorRegistry registry = new DescriptorRegistry(false);
        registry.registerFile(OkfEntry.getDescriptor().getFile());
        this.fieldMapper = new ProtoFieldMapperImpl(registry);
    }

    /**
     * Compiles a mapping against its payload types.
     *
     * @param mapping the rules
     * @param types the payload types and their imports
     * @return the compiled rules
     * @throws OkfRuleException when a payload type is unknown or an expression does not compile
     */
    public static OkfRules compile(OkfMapping mapping, OkfTypes types) {
        if (mapping.getConnectorId().isBlank()) {
            throw new OkfRuleException("the OKF mapping names no connector");
        }
        Map<String, Kind> kinds = new HashMap<>();
        for (OkfKindMapping kind : mapping.getKindsList()) {
            Descriptor payload = types.message(kind.getPayloadType());
            put(kinds, kind.getKind(), kind(payload, kind.getRulesList(), mapping.getCommonList(),
                    kind.getReadsContent()));
        }
        if (!mapping.getFallbackKindsList().isEmpty()) {
            Kind fallback = kind(null, mapping.getFallbackList(), mapping.getCommonList(), false);
            for (String kind : mapping.getFallbackKindsList()) {
                put(kinds, kind, fallback);
            }
        }
        return new OkfRules(mapping, kinds);
    }

    private static void put(Map<String, Kind> kinds, String name, Kind kind) {
        if (kinds.putIfAbsent(name, kind) != null) {
            throw new OkfRuleException("the OKF mapping lists kind " + name + " twice");
        }
    }

    private static Kind kind(Descriptor payload, List<OkfRule> rules, List<OkfRule> common,
            boolean readsContent) {
        CelEnvironmentFactory environment = CelEnvironmentFactory.builder()
                .addMessageVar("entity", Entity.getDescriptor())
                .addMessageVar(ENTRY, OkfEntry.getDescriptor())
                .addVar("actor", SimpleType.STRING)
                .addVar("now", SimpleType.TIMESTAMP)
                .addMessageVar(CONTENT, OkfContent.getDescriptor())
                .addFunctions(OkfFunctions.declarations(), OkfFunctions.bindings());
        OkfEntry.getDescriptor().getFile().getMessageTypes().forEach(environment::addMessageType);
        if (payload != null) {
            environment.addMessageVar("payload", payload);
        }
        CelEvaluator evaluator = new CelEvaluator(environment.advisoryBuilder()
                .setContainer(CelContainer.ofName(OkfEntry.getDescriptor().getFile().getPackage()))
                .addCompilerLibraries(CelExtensions.bindings(), CelExtensions.strings(), CelExtensions.lists())
                .addRuntimeLibraries(CelExtensions.strings(), CelExtensions.lists())
                .build());
        List<CelMappingRule> compiled = new ArrayList<>();
        for (OkfRule rule : concat(rules, common)) {
            compiled.add(compiled(evaluator, rule));
        }
        return new Kind(evaluator, compiled, payload, readsContent);
    }

    private static List<OkfRule> concat(List<OkfRule> first, List<OkfRule> second) {
        List<OkfRule> all = new ArrayList<>(first);
        all.addAll(second);
        return all;
    }

    private static CelMappingRule compiled(CelEvaluator evaluator, OkfRule rule) {
        if (rule.getTarget().isBlank() || rule.getSelector().isBlank()) {
            throw new OkfRuleException("an OKF rule needs a target and a selector: " + rule);
        }
        try {
            if (!rule.getFilter().isBlank()) {
                evaluator.precompile(rule.getFilter());
            }
            evaluator.precompile(rule.getSelector());
        } catch (RuntimeException e) {
            throw new OkfRuleException("OKF rule for " + rule.getTarget() + " does not compile: "
                    + e.getMessage(), e);
        }
        return new CelMappingRule(rule.getFilter().isBlank() ? null : rule.getFilter(), rule.getSelector(),
                rule.getTarget());
    }

    /**
     * The connector the rules are for.
     *
     * @return the connector id
     */
    public String connectorId() {
        return mapping.getConnectorId();
    }

    /**
     * The rules as loaded.
     *
     * @return the mapping
     */
    public OkfMapping mapping() {
        return mapping;
    }

    /**
     * The kinds the rules write.
     *
     * @return the kinds
     */
    public Set<String> kinds() {
        return kinds.keySet();
    }

    /**
     * Whether the rules of a kind read the entity's content.
     *
     * @param kind the entity kind
     * @return true when the kind's mapping sets {@code reads_content}
     */
    public boolean readsContent(String kind) {
        Kind rules = kinds.get(kind);
        return rules != null && rules.readsContent();
    }

    /**
     * Maps an entity without its content.
     *
     * @param entity the entity
     * @param now the time a missing timestamp stands for
     * @return the entry, or empty when the rules write no entry for the entity's kind
     * @throws OkfRuleException when the payload does not parse or a rule fails
     */
    public Optional<OkfEntry> entry(Entity entity, Timestamp now) {
        return entry(entity, OkfContent.getDefaultInstance(), now);
    }

    /**
     * Maps an entity.
     *
     * @param entity the entity
     * @param content the length and digest of the entity's content; the default instance when it was not read
     * @param now the time a missing timestamp stands for
     * @return the entry, or empty when the rules write no entry for the entity's kind
     * @throws OkfRuleException when the payload does not parse, a rule fails, or the rules set a
     *     {@code resource_content} that is not {@code content}
     */
    public Optional<OkfEntry> entry(Entity entity, OkfContent content, Timestamp now) {
        Kind kind = kinds.get(entity.getRef().getKind());
        if (kind == null) {
            return Optional.empty();
        }
        Map<String, Object> bindings = new HashMap<>();
        bindings.put("entity", entity);
        bindings.put("actor", mapping.getActor());
        bindings.put("now", now);
        bindings.put(CONTENT, content);
        if (kind.payload() != null) {
            bindings.put("payload", payload(entity, kind.payload()));
        }
        OkfEntry.Builder entry = OkfEntry.newBuilder();
        try {
            new CelProtoMapper(fieldMapper, kind.evaluator(), ENTRY, bindings).map(entry, kind.rules());
        } catch (MappingException | RuntimeException e) {
            throw new OkfRuleException("OKF rules failed on " + entity.getRef().getKind() + " "
                    + entity.getRef().getNativeId() + ": " + e.getMessage(), e);
        }
        if (entry.hasResourceContent() && !entry.getResourceContent().equals(content)) {
            throw new OkfRuleException("the OKF rules set resource_content of " + entity.getRef().getKind() + " "
                    + entity.getRef().getNativeId() + " to something other than its content");
        }
        return Optional.of(entry.build());
    }

    private static DynamicMessage payload(Entity entity, Descriptor type) {
        String url = entity.getPayload().getTypeUrl();
        if (!url.substring(url.lastIndexOf('/') + 1).equals(type.getFullName())) {
            throw new OkfRuleException(entity.getRef().getKind() + " " + entity.getRef().getNativeId()
                    + " carries " + url + ", not " + type.getFullName());
        }
        try {
            return DynamicMessage.parseFrom(type, entity.getPayload().getValue());
        } catch (InvalidProtocolBufferException e) {
            throw new OkfRuleException(entity.getRef().getKind() + " " + entity.getRef().getNativeId()
                    + " has a payload that does not parse as " + type.getFullName(), e);
        }
    }
}
