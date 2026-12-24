package ai.pipestream.integration.catalog;

import ai.pipestream.integration.catalog.Schemas.Types;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.ConnectionContext;
import ai.pipestream.integration.v1.ConnectionStatus;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.ConnectorRegistration;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.CreateConnectionResponse;
import ai.pipestream.integration.v1.DeleteConnectionRequest;
import ai.pipestream.integration.v1.DeleteConnectionResponse;
import ai.pipestream.integration.v1.DeleteSinkBindingRequest;
import ai.pipestream.integration.v1.DeleteSinkBindingResponse;
import ai.pipestream.integration.v1.DeleteTransformRequest;
import ai.pipestream.integration.v1.DeleteTransformResponse;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.DescribeSinkRequest;
import ai.pipestream.integration.v1.GetConnectionRequest;
import ai.pipestream.integration.v1.GetConnectionResponse;
import ai.pipestream.integration.v1.GetSchemaRequest;
import ai.pipestream.integration.v1.GetSchemaResponse;
import ai.pipestream.integration.v1.GetTransformRequest;
import ai.pipestream.integration.v1.GetTransformResponse;
import ai.pipestream.integration.v1.HookPhase;
import ai.pipestream.integration.v1.HookRegistration;
import ai.pipestream.integration.v1.ListConnectionsRequest;
import ai.pipestream.integration.v1.ListConnectionsResponse;
import ai.pipestream.integration.v1.ListConnectorsResponse;
import ai.pipestream.integration.v1.ListHooksRequest;
import ai.pipestream.integration.v1.ListHooksResponse;
import ai.pipestream.integration.v1.ListSinkBindingsRequest;
import ai.pipestream.integration.v1.ListSinkBindingsResponse;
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
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.SinkDescriptor;
import ai.pipestream.integration.v1.SinkRegistration;
import ai.pipestream.integration.v1.SinkServiceGrpc;
import ai.pipestream.integration.v1.Transform;
import ai.pipestream.integration.v1.UnregisterConnectorRequest;
import ai.pipestream.integration.v1.UnregisterConnectorResponse;
import ai.pipestream.integration.v1.UnregisterHookRequest;
import ai.pipestream.integration.v1.UnregisterHookResponse;
import ai.pipestream.integration.v1.UnregisterSinkRequest;
import ai.pipestream.integration.v1.UnregisterSinkResponse;
import ai.pipestream.integration.v1.UpdateConnectionRequest;
import ai.pipestream.integration.v1.UpdateConnectionResponse;
import com.google.protobuf.Any;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.FieldMask;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Parser;
import com.google.protobuf.Timestamp;
import com.google.protobuf.util.FieldMaskUtil;
import com.google.rpc.Code;
import io.grpc.Channel;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * The catalog of {@code ai.pipestream.integration.v1}: registered connectors,
 * hooks, sinks, sink bindings, transforms and connections, with the rules of
 * {@code catalog.proto}. Every call changes the store as a whole or not at
 * all. Safe for use from many threads.
 */
public final class Catalog implements AutoCloseable {

    private static final String IDS = "id";
    private static final String CONNECTORS = "connector";
    private static final String SINKS = "sink";
    private static final String HOOKS = "hook";
    private static final String HOOK_ORDER = "hook-order";
    private static final String DECLARED_HOOKS = "declared-hook";
    private static final String HOOK_OWNERS = "hook-owner";
    private static final String BINDINGS = "binding";
    private static final String SINK_BINDINGS = "sink-binding";
    private static final String CONNECTION_BINDINGS = "connection-binding";
    private static final String CONNECTIONS = "connection";
    private static final String SECRETS = "secret";
    private static final String SCHEMAS = "schema";
    private static final String TRANSFORMS = "transform";
    private static final String TRANSFORM_VERSIONS = "transform-version";
    private static final String TRANSFORM_COUNTERS = "transform-counter";

    private static final String CONNECTOR = "connector";
    private static final String SINK = "sink";
    private static final String HOOK = "hook";
    private static final String TRANSFORM = "transform";

    private static final int DEFAULT_PAGE = 100;
    private static final int LARGEST_PAGE = 1_000;
    private static final int SCAN = 256;
    private static final int CACHED_SCHEMAS = 64;
    private static final byte[] NOTHING = new byte[0];
    private static final FieldMaskUtil.MergeOptions REPLACE = new FieldMaskUtil.MergeOptions()
            .setReplaceMessageFields(true).setReplaceRepeatedFields(true).setReplacePrimitiveFields(true);

    private final Object lock = new Object();
    private final CatalogStore store;
    private final SecretSeal seal;
    private final LedgerPositions ledger;
    private final Function<String, ManagedChannel> endpoints;
    private final TransformCompiler compiler;
    private final InstantSource clock;
    private final Duration describeTimeout;
    private final Map<String, Types> schemas = new LinkedHashMap<>(16, 0.75f, true) {
        private static final long serialVersionUID = 1L;

        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Types> eldest) {
            return size() > CACHED_SCHEMAS;
        }
    };

    private Catalog(Builder builder, CatalogStore store) {
        this.store = store;
        this.seal = Objects.requireNonNull(builder.seal, "a catalog needs a secret seal");
        this.ledger = Objects.requireNonNull(builder.ledger, "a catalog needs the ledger");
        this.endpoints = Objects.requireNonNull(builder.endpoints, "a catalog needs channels to its endpoints");
        this.compiler = Objects.requireNonNull(builder.compiler, "a catalog needs a transform compiler");
        this.clock = builder.clock;
        this.describeTimeout = builder.describeTimeout;
    }

    /**
     * Starts the configuration of a catalog.
     *
     * @return a builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /** Configures and opens a {@link Catalog}. */
    public static final class Builder {

        private String jdbcUrl = "";
        private CatalogStore store;
        private SecretSeal seal;
        private LedgerPositions ledger;
        private Function<String, ManagedChannel> endpoints;
        private TransformCompiler compiler;
        private InstantSource clock = InstantSource.system();
        private Duration describeTimeout = Duration.ofSeconds(30);

        private Builder() {
        }

        /**
         * Keeps the catalog in a SQLite database. Without it the catalog is
         * kept in memory and lost with the process.
         *
         * @param url a {@code jdbc:sqlite:} URL
         * @return this builder
         */
        public Builder jdbc(String url) {
            this.jdbcUrl = url;
            return this;
        }

        /**
         * Sets how secrets are sealed for storage. Required.
         *
         * @param seal the seal
         * @return this builder
         */
        public Builder seal(SecretSeal seal) {
            this.seal = seal;
            return this;
        }

        /**
         * Sets the ledger that hands out positions. Required.
         *
         * @param ledger the ledger
         * @return this builder
         */
        public Builder ledger(LedgerPositions ledger) {
            this.ledger = ledger;
            return this;
        }

        /**
         * Sets how the catalog opens a channel to an endpoint it describes.
         * Required.
         *
         * @param endpoints gives a channel for a gRPC target; the catalog
         *     shuts the channel down after the call
         * @return this builder
         */
        public Builder endpoints(Function<String, ManagedChannel> endpoints) {
            this.endpoints = endpoints;
            return this;
        }

        /**
         * Sets the compiler of transforms. Required.
         *
         * @param compiler the compiler
         * @return this builder
         */
        public Builder transformCompiler(TransformCompiler compiler) {
            this.compiler = compiler;
            return this;
        }

        /**
         * Sets how long a Describe call may take. 30 seconds without it.
         *
         * @param timeout the deadline of one call
         * @return this builder
         */
        public Builder describeTimeout(Duration timeout) {
            this.describeTimeout = timeout;
            return this;
        }

        /**
         * Sets the clock the catalog stamps rows with.
         *
         * @param clock the clock
         * @return this builder
         */
        public Builder clock(InstantSource clock) {
            this.clock = clock;
            return this;
        }

        Builder store(CatalogStore store) {
            this.store = store;
            return this;
        }

        /**
         * Opens the catalog.
         *
         * @return the catalog
         * @throws SQLException when the database cannot be opened
         * @throws NullPointerException when the seal, the ledger, the endpoints
         *     or the transform compiler are missing
         */
        public Catalog build() throws SQLException {
            Objects.requireNonNull(seal, "a catalog needs a secret seal");
            Objects.requireNonNull(ledger, "a catalog needs the ledger");
            Objects.requireNonNull(endpoints, "a catalog needs channels to its endpoints");
            Objects.requireNonNull(compiler, "a catalog needs a transform compiler");
            if (store != null) {
                return new Catalog(this, store);
            }
            return new Catalog(this, jdbcUrl.isEmpty() ? new MemoryCatalogStore() : SqliteCatalogStore.open(jdbcUrl));
        }
    }

    /** Releases the store. */
    @Override
    public void close() {
        synchronized (lock) {
            store.close();
        }
    }

    // ------------------------------------------------------------------
    // Connectors
    // ------------------------------------------------------------------

    /**
     * Registers a connector endpoint, or refreshes its registration, from
     * what its Describe answers.
     *
     * @param request the endpoint and what the caller allows
     * @return the stored registration
     */
    public RegisterConnectorResponse registerConnector(RegisterConnectorRequest request) {
        String endpoint = required(request.getEndpoint(), "endpoint");
        ConnectorDescriptor described = describe(endpoint, "ConnectorService",
                channel -> ConnectorServiceGrpc.newBlockingStub(channel)
                        .withDeadlineAfter(describeTimeout.toMillis(), TimeUnit.MILLISECONDS)
                        .describe(DescribeRequest.getDefaultInstance()).getConnector());
        Types types = described(endpoint, () -> Rules.connector(described));
        String id = described.getConnectorId();
        long position = startPosition(described.getHooksList());
        ConnectorRegistration registration = ConnectorRegistration.newBuilder()
                .setEndpoint(endpoint)
                .setConnector(described)
                .setSchemaFingerprint(Schemas.fingerprint(described.getTypes()))
                .setDescribedAt(now())
                .build();
        return atomic(() -> {
            claim(id, CONNECTOR);
            ConnectorRegistration stored = read(CONNECTORS, id, ConnectorRegistration.parser());
            if (stored != null) {
                if (!stored.getEndpoint().equals(endpoint) && !request.getReplace()) {
                    throw CatalogErrors.reasoned(Code.ALREADY_EXISTS, CatalogErrors.CONNECTOR_EXISTS,
                            "connector " + id + " is registered at " + stored.getEndpoint()
                                    + "; set replace to move it");
                }
                if (!request.getAllowBreaking()) {
                    List<String> breaks = Rules.breaks(stored.getConnector(), types(stored.getSchemaFingerprint()),
                            described, types);
                    if (!breaks.isEmpty()) {
                        throw CatalogErrors.reasoned(Code.FAILED_PRECONDITION, CatalogErrors.SCHEMA_INCOMPATIBLE,
                                "connector " + id + " no longer reads what is stored: "
                                        + String.join("; ", breaks));
                    }
                }
            }
            retain(described.getTypes());
            declare(id, endpoint, described.getHooksList(), position);
            store.put(CONNECTORS, id, registration.toByteArray());
            return RegisterConnectorResponse.newBuilder().setRegistration(registration).build();
        });
    }

    /**
     * Removes a connector and the hooks it declared.
     *
     * @param request the connector
     * @return the id removed
     */
    public UnregisterConnectorResponse unregisterConnector(UnregisterConnectorRequest request) {
        String id = required(request.getConnectorId(), "connector_id");
        return atomic(() -> {
            if (store.get(CONNECTORS, id) == null) {
                throw CatalogErrors.notFound("connector " + id);
            }
            for (String hook : under(DECLARED_HOOKS, id + ":")) {
                dropHook(hook);
                store.delete(DECLARED_HOOKS, id + ":" + hook);
            }
            store.delete(CONNECTORS, id);
            store.delete(IDS, id);
            return UnregisterConnectorResponse.newBuilder().setConnectorId(id).build();
        });
    }

    /**
     * Lists every registered connector.
     *
     * @return the registrations in connector_id order
     */
    public ListConnectorsResponse listConnectors() {
        return atomic(() -> ListConnectorsResponse.newBuilder()
                .addAllConnectors(all(CONNECTORS, ConnectorRegistration.parser())).build());
    }

    /**
     * Reads a retained descriptor set.
     *
     * @param request the fingerprint
     * @return the set as it was registered
     */
    public GetSchemaResponse getSchema(GetSchemaRequest request) {
        String fingerprint = required(request.getSchemaFingerprint(), "schema_fingerprint");
        return atomic(() -> {
            FileDescriptorSet set = read(SCHEMAS, fingerprint, FileDescriptorSet.parser());
            if (set == null) {
                throw CatalogErrors.notFound("schema " + fingerprint);
            }
            return GetSchemaResponse.newBuilder().setTypes(set).build();
        });
    }

    /**
     * The fingerprint the catalog keeps a descriptor set under, as in a
     * registration's schema_fingerprint.
     *
     * @param set the descriptor set
     * @return its fingerprint
     */
    public static String schemaFingerprint(FileDescriptorSet set) {
        return Schemas.fingerprint(set);
    }

    /**
     * Looks up a message type in a retained descriptor set.
     *
     * @param schemaFingerprint the set's fingerprint, such as a
     *     registration's schema_fingerprint
     * @param fullName the type's full name
     * @return the type, or empty when the set holds no message of that name
     * @throws IllegalStateException when no set of that fingerprint is retained
     */
    public Optional<Descriptor> messageType(String schemaFingerprint, String fullName) {
        return atomic(() -> Optional.ofNullable(types(schemaFingerprint).message(fullName)));
    }

    // ------------------------------------------------------------------
    // Hooks
    // ------------------------------------------------------------------

    /**
     * Registers a hook, or replaces one that was registered this way. A
     * POST hook gets its start_position when its id is first registered
     * under its version.
     *
     * @param request the hook and whether it may replace one
     * @return the stored hook
     */
    public RegisterHookResponse registerHook(RegisterHookRequest request) {
        HookRegistration hook = request.getHook();
        long position = startPosition(List.of(hook));
        return atomic(() -> {
            String id = checked(() -> Rules.id(hook.getHookId(), "hook.hook_id"));
            required(hook.getEndpoint(), "hook.endpoint");
            ConnectorRegistration connector = hook.getConnectorId().isEmpty()
                    ? null : read(CONNECTORS, hook.getConnectorId(), ConnectorRegistration.parser());
            Types connectorTypes = connector == null ? null : types(connector.getSchemaFingerprint());
            checked(() -> Rules.hook(hook, connectorTypes));
            String owner = text(HOOK_OWNERS, id);
            if (owner != null) {
                throw CatalogErrors.precondition("hook " + id + " is declared by connector " + owner
                        + "; it changes when that connector is registered again");
            }
            claim(id, HOOK);
            if (store.get(HOOKS, id) != null && !request.getReplace()) {
                throw CatalogErrors.exists("hook " + id + " is registered; set replace to change it");
            }
            return RegisterHookResponse.newBuilder().setHook(putHook(hook, position)).build();
        });
    }

    /**
     * Removes a hook that was registered through {@link #registerHook}.
     *
     * @param request the hook
     * @return the id removed
     */
    public UnregisterHookResponse unregisterHook(UnregisterHookRequest request) {
        String id = required(request.getHookId(), "hook_id");
        return atomic(() -> {
            if (store.get(HOOKS, id) == null) {
                throw CatalogErrors.notFound("hook " + id);
            }
            String owner = text(HOOK_OWNERS, id);
            if (owner != null) {
                throw CatalogErrors.precondition("hook " + id + " is declared by connector " + owner
                        + "; it goes when that connector no longer declares it or is unregistered");
            }
            dropHook(id);
            return UnregisterHookResponse.newBuilder().setHookId(id).build();
        });
    }

    /**
     * Lists hooks in run order: by action, phase, order, hook_id.
     *
     * @param request the filters and the page
     * @return one page of hooks
     */
    public ListHooksResponse listHooks(ListHooksRequest request) {
        if (request.getAction() == Action.UNRECOGNIZED) {
            throw CatalogErrors.invalid("action is not one this service knows");
        }
        return atomic(() -> {
            Paged<HookRegistration> page = page(HOOK_ORDER, request.getPageSize(), request.getPageToken(),
                    entry -> read(HOOKS, new String(entry.value(), StandardCharsets.UTF_8),
                            HookRegistration.parser()),
                    hook -> (request.getConnectorId().isEmpty() || hook.getConnectorId().isEmpty()
                            || hook.getConnectorId().equals(request.getConnectorId()))
                            && (request.getAction() == Action.ACTION_UNSPECIFIED
                            || hook.getAction() == request.getAction()));
            return ListHooksResponse.newBuilder().addAllHooks(page.items()).setNextPageToken(page.next()).build();
        });
    }

    // ------------------------------------------------------------------
    // Sinks and bindings
    // ------------------------------------------------------------------

    /**
     * Registers a sink endpoint, or refreshes its registration, from what
     * its DescribeSink answers.
     *
     * @param request the endpoint and whether it may replace another
     * @return the stored registration
     */
    public RegisterSinkResponse registerSink(RegisterSinkRequest request) {
        String endpoint = required(request.getEndpoint(), "endpoint");
        SinkDescriptor described = describe(endpoint, "SinkService",
                channel -> SinkServiceGrpc.newBlockingStub(channel)
                        .withDeadlineAfter(describeTimeout.toMillis(), TimeUnit.MILLISECONDS)
                        .describeSink(DescribeSinkRequest.getDefaultInstance()).getSink());
        described(endpoint, () -> Rules.sink(described));
        String id = described.getSinkId();
        SinkRegistration registration = SinkRegistration.newBuilder()
                .setEndpoint(endpoint)
                .setSink(described)
                .setSchemaFingerprint(Schemas.fingerprint(described.getTypes()))
                .setDescribedAt(now())
                .build();
        return atomic(() -> {
            claim(id, SINK);
            SinkRegistration stored = read(SINKS, id, SinkRegistration.parser());
            if (stored != null && !stored.getEndpoint().equals(endpoint) && !request.getReplace()) {
                throw CatalogErrors.exists(
                        "sink " + id + " is registered at " + stored.getEndpoint() + "; set replace to move it");
            }
            retain(described.getTypes());
            store.put(SINKS, id, registration.toByteArray());
            return RegisterSinkResponse.newBuilder().setRegistration(registration).build();
        });
    }

    /**
     * Removes a sink and its bindings.
     *
     * @param request the sink
     * @return the id removed
     */
    public UnregisterSinkResponse unregisterSink(UnregisterSinkRequest request) {
        String id = required(request.getSinkId(), "sink_id");
        return atomic(() -> {
            if (store.get(SINKS, id) == null) {
                throw CatalogErrors.notFound("sink " + id);
            }
            for (String binding : under(SINK_BINDINGS, id + ":")) {
                dropBinding(read(BINDINGS, binding, SinkBinding.parser()));
            }
            store.delete(SINKS, id);
            store.delete(IDS, id);
            return UnregisterSinkResponse.newBuilder().setSinkId(id).build();
        });
    }

    /**
     * Lists every registered sink.
     *
     * @return the registrations in sink_id order
     */
    public ListSinksResponse listSinks() {
        return atomic(() -> ListSinksResponse.newBuilder().addAllSinks(all(SINKS, SinkRegistration.parser())).build());
    }

    /**
     * Creates or replaces a sink binding. The first put takes the binding's
     * start position from the ledger, after the access refresh a
     * resolve_access binding needs.
     *
     * @param request the binding and the secrets to remove
     * @return the stored binding, secrets cleared
     */
    public PutSinkBindingResponse putSinkBinding(PutSinkBindingRequest request) {
        SinkBinding sent = request.getBinding();
        String id = sent.getBindingId().isEmpty()
                ? UUID.randomUUID().toString()
                : checked(() -> Rules.id(sent.getBindingId(), "binding.binding_id"));
        boolean first = atomic(() -> {
            bind(id, request, 0, false);
            return store.get(BINDINGS, id) == null;
        });
        long start = 0;
        if (first && !sent.getBackfill()) {
            if (sent.getResolveAccess()) {
                List<String> connections = sent.getConnectionId().isEmpty()
                        ? atomic(() -> under(CONNECTIONS, ""))
                        : List.of(sent.getConnectionId());
                for (String connection : connections) {
                    ledger(() -> {
                        ledger.refreshAccess(connection);
                        return 0L;
                    });
                }
            }
            start = ledger(ledger::take);
        }
        long position = start;
        return atomic(() -> PutSinkBindingResponse.newBuilder().setBinding(bind(id, request, position, true)).build());
    }

    /**
     * Lists sink bindings in binding_id order.
     *
     * @param request the connection filter and the page
     * @return one page of bindings, secrets cleared
     */
    public ListSinkBindingsResponse listSinkBindings(ListSinkBindingsRequest request) {
        return atomic(() -> {
            Paged<SinkBinding> page = page(BINDINGS, request.getPageSize(), request.getPageToken(),
                    entry -> parse(SinkBinding.parser(), entry.value()),
                    binding -> request.getConnectionId().isEmpty()
                            || binding.getConnectionId().equals(request.getConnectionId()));
            return ListSinkBindingsResponse.newBuilder()
                    .addAllBindings(page.items()).setNextPageToken(page.next()).build();
        });
    }

    /**
     * Removes a sink binding and its stored secrets.
     *
     * @param request the binding
     * @return the id removed
     */
    public DeleteSinkBindingResponse deleteSinkBinding(DeleteSinkBindingRequest request) {
        String id = required(request.getBindingId(), "binding_id");
        return atomic(() -> {
            SinkBinding binding = read(BINDINGS, id, SinkBinding.parser());
            if (binding == null) {
                throw CatalogErrors.notFound("binding " + id);
            }
            dropBinding(binding);
            return DeleteSinkBindingResponse.newBuilder().setBindingId(id).build();
        });
    }

    /**
     * Reads the stored secrets of a sink binding, for the delivery to the
     * sink itself.
     *
     * @param bindingId the binding
     * @return the secrets message, or the empty {@code Any} when none is
     *     stored
     */
    public Any bindingSecrets(String bindingId) {
        return atomic(() -> {
            if (store.get(BINDINGS, bindingId) == null) {
                throw CatalogErrors.notFound("binding " + bindingId);
            }
            Any secrets = secret("binding:" + bindingId);
            return secrets == null ? Any.getDefaultInstance() : secrets;
        });
    }

    // ------------------------------------------------------------------
    // Transforms
    // ------------------------------------------------------------------

    /**
     * Stores a transform after compiling it, as a new version when its
     * definition changed.
     *
     * @param request the transform
     * @return the stored transform with its version and fingerprint
     */
    public PutTransformResponse putTransform(PutTransformRequest request) {
        Transform sent = request.getTransform().toBuilder()
                .clearVersion().clearFingerprint().clearUpdatedAt().clearSchemaFingerprint().build();
        Types own = checked(() -> Rules.transform(sent));
        String id = sent.getTransformId();
        FileDescriptorSet set = definitionTypes(sent);
        return atomic(() -> {
            claim(id, TRANSFORM);
            compile(sent, own, (transform, types) -> {
                compiler.compile(transform, types);
                return transform;
            });
            String fingerprint = transformFingerprint(sent);
            Transform current = read(TRANSFORMS, id, Transform.parser());
            Transform stored;
            if (current != null && current.getFingerprint().equals(fingerprint)) {
                stored = current.toBuilder().setDisplayName(sent.getDisplayName()).build();
            } else {
                String counted = text(TRANSFORM_COUNTERS, id);
                long version = (counted == null ? 0 : Long.parseLong(counted)) + 1;
                store.put(TRANSFORM_COUNTERS, id, Long.toString(version).getBytes(StandardCharsets.UTF_8));
                stored = sent.toBuilder()
                        .setVersion(version)
                        .setFingerprint(fingerprint)
                        .setUpdatedAt(now())
                        .setSchemaFingerprint(set.getFileCount() == 0 ? "" : retain(set))
                        .build();
                if (store.get(TRANSFORM_VERSIONS, id + ":" + fingerprint) == null) {
                    store.put(TRANSFORM_VERSIONS, id + ":" + fingerprint, stored.toByteArray());
                }
            }
            store.put(TRANSFORMS, id, stored.toByteArray());
            return PutTransformResponse.newBuilder().setTransform(stored).build();
        });
    }

    /**
     * Compiles a transform against the types {@code PutTransform} compiles
     * it against: the definition's own, else those a registered connector,
     * hook or transform holds. Nothing is stored.
     *
     * @param transform the transform; it needs no transform_id
     * @param compiler compiles the transform against the message types it
     *     is given by full name, which it may ask for only until it
     *     returns, and throws {@link IllegalArgumentException} when the
     *     transform does not compile
     * @param <T> what the compiler returns
     * @return what the compiler returned
     * @throws StatusRuntimeException INVALID_ARGUMENT when the definition
     *     lacks a required field or does not compile; FAILED_PRECONDITION
     *     when its source or output type is in neither set of types
     */
    public <T> T compileTransform(Transform transform,
            BiFunction<Transform, Function<String, Descriptor>, T> compiler) {
        Types own = checked(() -> Rules.definition(transform));
        return atomic(() -> compile(transform, own, compiler));
    }

    /**
     * The fingerprint {@code PutTransform} assigns to a definition.
     *
     * @param transform a transform that holds a definition
     * @return the fingerprint of its mapping or projection
     */
    public static String transformFingerprint(Transform transform) {
        return transform.getDefinitionCase() == Transform.DefinitionCase.MAPPING
                ? Schemas.fingerprint("mapping", transform.getMapping())
                : Schemas.fingerprint("projection", transform.getProjection());
    }

    /**
     * The fingerprint of the descriptor set a transform's output payload
     * type comes from: the definition's own when it holds the type, else
     * that of the registered connector, hook or transform that holds it.
     *
     * @param transform a transform that holds a definition
     * @return the schema fingerprint, or empty when no set holds the type
     * @throws StatusRuntimeException INVALID_ARGUMENT when the definition's
     *     descriptor set does not build
     */
    public String outputSchemaFingerprint(Transform transform) {
        FileDescriptorSet set = definitionTypes(transform);
        String outputType = outputType(transform);
        return atomic(() -> {
            if (checked(() -> types(set)).message(outputType) != null) {
                return Schemas.fingerprint(set);
            }
            Held held = holder(outputType);
            return held == null ? "" : held.schemaFingerprint();
        });
    }

    /**
     * Reads a transform: its current version, or a retained one by
     * fingerprint.
     *
     * @param request the transform and an optional fingerprint
     * @return the transform
     */
    public GetTransformResponse getTransform(GetTransformRequest request) {
        String id = required(request.getTransformId(), "transform_id");
        return atomic(() -> {
            Transform transform = request.getFingerprint().isEmpty()
                    ? read(TRANSFORMS, id, Transform.parser())
                    : read(TRANSFORM_VERSIONS, id + ":" + request.getFingerprint(), Transform.parser());
            if (transform == null) {
                throw CatalogErrors.notFound(request.getFingerprint().isEmpty()
                        ? "transform " + id
                        : "version " + request.getFingerprint() + " of transform " + id);
            }
            return GetTransformResponse.newBuilder().setTransform(transform).build();
        });
    }

    /**
     * Lists transforms in transform_id order.
     *
     * @param request the source type filter and the page
     * @return one page of transforms
     */
    public ListTransformsResponse listTransforms(ListTransformsRequest request) {
        return atomic(() -> {
            Paged<Transform> page = page(TRANSFORMS, request.getPageSize(), request.getPageToken(),
                    entry -> parse(Transform.parser(), entry.value()),
                    transform -> request.getSourceType().isEmpty()
                            || sourceType(transform).equals(request.getSourceType()));
            return ListTransformsResponse.newBuilder()
                    .addAllTransforms(page.items()).setNextPageToken(page.next()).build();
        });
    }

    /**
     * Removes a transform. Its retained versions stay readable by
     * fingerprint.
     *
     * @param request the transform
     * @return the id removed
     */
    public DeleteTransformResponse deleteTransform(DeleteTransformRequest request) {
        String id = required(request.getTransformId(), "transform_id");
        return atomic(() -> {
            if (store.get(TRANSFORMS, id) == null) {
                throw CatalogErrors.notFound("transform " + id);
            }
            store.delete(TRANSFORMS, id);
            store.delete(IDS, id);
            return DeleteTransformResponse.newBuilder().setTransformId(id).build();
        });
    }

    // ------------------------------------------------------------------
    // Connections
    // ------------------------------------------------------------------

    /**
     * Creates a connection of a registered connector.
     *
     * @param request the connection with its settings and secrets
     * @return the stored row, secrets cleared
     */
    public CreateConnectionResponse createConnection(CreateConnectionRequest request) {
        Connection sent = request.getConnection();
        String id = sent.getConnectionId().isEmpty()
                ? UUID.randomUUID().toString()
                : checked(() -> Rules.id(sent.getConnectionId(), "connection.connection_id"));
        String connectorId = required(sent.getConnectorId(), "connection.connector_id");
        return atomic(() -> {
            if (store.get(CONNECTIONS, id) != null) {
                throw CatalogErrors.exists("connection " + id + " exists");
            }
            ConnectorRegistration connector = read(CONNECTORS, connectorId, ConnectorRegistration.parser());
            if (connector == null) {
                throw CatalogErrors.notFound("connector " + connectorId);
            }
            Types types = types(connector.getSchemaFingerprint());
            String owner = "connector " + connectorId;
            Timestamp now = now();
            Connection.Builder stored = Connection.newBuilder()
                    .setConnectionId(id)
                    .setConnectorId(connectorId)
                    .setDisplayName(sent.getDisplayName())
                    .setCreatedAt(now)
                    .setUpdatedAt(now);
            if (sent.hasSettings()) {
                stored.setSettings(settings(sent.getSettings(), connector.getConnector().getSettingsType(), types,
                        "connection.settings", owner));
            }
            DynamicMessage secrets = secrets("connection:" + id, sent.hasSecrets() ? sent.getSecrets() : null,
                    List.of(), connector.getConnector().getSecretsType(), types, "connection.secrets", owner);
            keep("connection:" + id, secrets);
            if (secrets != null) {
                stored.addAllStoredSecrets(Typed.set(secrets));
            }
            store.put(CONNECTIONS, id, stored.build().toByteArray());
            return CreateConnectionResponse.newBuilder().setConnection(stored).build();
        });
    }

    /**
     * Reads one connection.
     *
     * @param request the connection
     * @return the row, secrets cleared
     */
    public GetConnectionResponse getConnection(GetConnectionRequest request) {
        String id = required(request.getConnectionId(), "connection_id");
        return atomic(() -> GetConnectionResponse.newBuilder().setConnection(connection(id)).build());
    }

    /**
     * Lists connections in connection_id order.
     *
     * @param request the connector filter and the page
     * @return one page of rows, secrets cleared
     */
    public ListConnectionsResponse listConnections(ListConnectionsRequest request) {
        return atomic(() -> {
            Paged<Connection> page = page(CONNECTIONS, request.getPageSize(), request.getPageToken(),
                    entry -> parse(Connection.parser(), entry.value()),
                    connection -> request.getConnectorId().isEmpty()
                            || connection.getConnectorId().equals(request.getConnectorId()));
            return ListConnectionsResponse.newBuilder()
                    .addAllConnections(page.items()).setNextPageToken(page.next()).build();
        });
    }

    /**
     * Patches a connection: the masked fields, the secrets sent and the
     * secrets to remove.
     *
     * @param request the new values, the mask and the secrets to remove
     * @return the row after the patch, secrets cleared
     */
    public UpdateConnectionResponse updateConnection(UpdateConnectionRequest request) {
        Connection sent = request.getConnection();
        String id = required(sent.getConnectionId(), "connection.connection_id");
        return atomic(() -> {
            Connection.Builder stored = connection(id).toBuilder();
            List<String> inSettings = new ArrayList<>();
            boolean wholeSettings = false;
            for (String path : request.getUpdateMask().getPathsList()) {
                if (path.equals("display_name")) {
                    stored.setDisplayName(sent.getDisplayName());
                } else if (path.equals("settings")) {
                    wholeSettings = true;
                } else if (path.startsWith("settings.")) {
                    inSettings.add(path.substring("settings.".length()));
                } else if (path.equals("secrets") || path.startsWith("secrets.")) {
                    throw CatalogErrors.invalid("update_mask must not name secrets; every field set in"
                            + " connection.secrets is stored and clear_secrets removes one");
                } else if (path.equals("connector_id")) {
                    throw CatalogErrors.invalid("a connection keeps its connector");
                } else {
                    throw CatalogErrors.invalid("update_mask path " + path + " cannot be updated");
                }
            }
            boolean typed = wholeSettings || !inSettings.isEmpty() || sent.hasSecrets()
                    || request.getClearSecretsCount() > 0;
            if (typed) {
                ConnectorRegistration connector = read(CONNECTORS, stored.getConnectorId(),
                        ConnectorRegistration.parser());
                if (connector == null) {
                    throw CatalogErrors.precondition("connector " + stored.getConnectorId() + " of connection " + id
                            + " is not registered, so its settings and secrets cannot be checked");
                }
                Types types = types(connector.getSchemaFingerprint());
                String owner = "connector " + stored.getConnectorId();
                String settingsType = connector.getConnector().getSettingsType();
                if (wholeSettings) {
                    if (sent.hasSettings()) {
                        stored.setSettings(settings(sent.getSettings(), settingsType, types,
                                "connection.settings", owner));
                    } else {
                        stored.clearSettings();
                    }
                }
                if (!inSettings.isEmpty()) {
                    stored.setSettings(patch(stored, sent, inSettings, settingsType, types, owner));
                }
                if (sent.hasSecrets() || request.getClearSecretsCount() > 0) {
                    DynamicMessage secrets = secrets("connection:" + id, sent.hasSecrets() ? sent.getSecrets() : null,
                            request.getClearSecretsList(), connector.getConnector().getSecretsType(), types,
                            "connection.secrets", owner);
                    keep("connection:" + id, secrets);
                    stored.clearStoredSecrets();
                    if (secrets != null) {
                        stored.addAllStoredSecrets(Typed.set(secrets));
                    }
                }
            }
            stored.setUpdatedAt(now());
            store.put(CONNECTIONS, id, stored.build().toByteArray());
            return UpdateConnectionResponse.newBuilder().setConnection(stored).build();
        });
    }

    /**
     * Deletes a connection, its stored secrets and the sink bindings made
     * for it.
     *
     * @param request the connection
     * @return the id removed
     */
    public DeleteConnectionResponse deleteConnection(DeleteConnectionRequest request) {
        String id = required(request.getConnectionId(), "connection_id");
        return atomic(() -> {
            connection(id);
            for (String binding : under(CONNECTION_BINDINGS, id + ":")) {
                dropBinding(read(BINDINGS, binding, SinkBinding.parser()));
            }
            store.delete(CONNECTIONS, id);
            store.delete(SECRETS, "connection:" + id);
            return DeleteConnectionResponse.newBuilder().setConnectionId(id).build();
        });
    }

    /**
     * Resolves a connection for a call to its connector: its settings and
     * its stored secrets.
     *
     * @param connectionId the connection
     * @return the context to hand to the connector, and to nothing else
     */
    public ConnectionContext context(String connectionId) {
        return atomic(() -> {
            Connection connection = connection(connectionId);
            ConnectionContext.Builder context = ConnectionContext.newBuilder().setConnectionId(connectionId);
            if (connection.hasSettings()) {
                context.setSettings(connection.getSettings());
            }
            Any secrets = secret("connection:" + connectionId);
            if (secrets != null) {
                context.setSecrets(secrets);
            }
            return context.build();
        });
    }

    /**
     * Records how a probe of a connection ended.
     *
     * @param connectionId the connection
     * @param error empty when the probe succeeded; else what failed, without
     *     secrets
     * @return the row after the probe
     */
    public Connection recordProbe(String connectionId, String error) {
        return atomic(() -> {
            Timestamp now = now();
            Connection probed = connection(connectionId).toBuilder()
                    .setStatus(error.isEmpty()
                            ? ConnectionStatus.CONNECTION_STATUS_READY
                            : ConnectionStatus.CONNECTION_STATUS_ERROR)
                    .setLastError(error)
                    .setLastTestedAt(now)
                    .setUpdatedAt(now)
                    .build();
            store.put(CONNECTIONS, connectionId, probed.toByteArray());
            return probed;
        });
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    private record Paged<T>(List<T> items, String next) {
    }

    private <T> T atomic(Supplier<T> work) {
        synchronized (lock) {
            return store.atomic(work);
        }
    }

    private <T> T ledger(Supplier<T> call) {
        try {
            return call.get();
        } catch (StatusRuntimeException e) {
            throw Status.fromCode(e.getStatus().getCode())
                    .withDescription("the ledger did not answer: " + e.getStatus().getDescription())
                    .withCause(e).asRuntimeException();
        }
    }

    private <T> T describe(String endpoint, String service, Function<Channel, T> call) {
        ManagedChannel channel;
        try {
            channel = endpoints.apply(endpoint);
        } catch (IllegalArgumentException e) {
            throw CatalogErrors.invalid("endpoint " + endpoint + " is not a gRPC target: " + e.getMessage());
        }
        try {
            return call.apply(channel);
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() == Status.Code.UNIMPLEMENTED) {
                throw CatalogErrors.precondition(endpoint + " does not serve " + service);
            }
            throw Status.UNAVAILABLE
                    .withDescription(service + " at " + endpoint + " did not describe itself: " + e.getMessage())
                    .withCause(e).asRuntimeException();
        } finally {
            channel.shutdownNow();
        }
    }

    private static <T> T described(String endpoint, Supplier<T> check) {
        try {
            return check.get();
        } catch (IllegalArgumentException e) {
            throw CatalogErrors.precondition("what " + endpoint + " describes cannot be registered: "
                    + e.getMessage());
        }
    }

    private static <T> T checked(Supplier<T> check) {
        try {
            return check.get();
        } catch (IllegalArgumentException e) {
            throw CatalogErrors.invalid(e.getMessage());
        }
    }

    private static String required(String value, String field) {
        if (value.isEmpty()) {
            throw CatalogErrors.invalid(field + " is required");
        }
        return value;
    }

    private Timestamp now() {
        Instant instant = clock.instant();
        return Timestamp.newBuilder().setSeconds(instant.getEpochSecond()).setNanos(instant.getNano()).build();
    }

    private void claim(String id, String kind) {
        String holder = text(IDS, id);
        if (holder == null) {
            store.put(IDS, id, kind.getBytes(StandardCharsets.UTF_8));
        } else if (!holder.equals(kind)) {
            throw CatalogErrors.exists("id " + id + " is taken by a " + holder + "; connectors, hooks, transforms"
                    + " and sinks share their ids");
        }
    }

    private String retain(FileDescriptorSet set) {
        String fingerprint = Schemas.fingerprint(set);
        if (store.get(SCHEMAS, fingerprint) == null) {
            store.put(SCHEMAS, fingerprint, set.toByteArray());
        }
        return fingerprint;
    }

    private Types types(String fingerprint) {
        Types cached = schemas.get(fingerprint);
        if (cached != null) {
            return cached;
        }
        FileDescriptorSet set = read(SCHEMAS, fingerprint, FileDescriptorSet.parser());
        if (set == null) {
            throw new IllegalStateException("schema " + fingerprint + " is not retained");
        }
        Types types = Schemas.types(set);
        schemas.put(fingerprint, types);
        return types;
    }

    private Types types(FileDescriptorSet set) {
        if (set.getFileCount() == 0) {
            return Types.NONE;
        }
        String fingerprint = Schemas.fingerprint(set);
        Types cached = schemas.get(fingerprint);
        if (cached == null) {
            cached = Schemas.types(set);
            schemas.put(fingerprint, cached);
        }
        return cached;
    }

    /**
     * Checks that a transform's source and output types are known and
     * compiles it against its own types, else the registered ones.
     */
    private <T> T compile(Transform transform, Types own,
            BiFunction<Transform, Function<String, Descriptor>, T> compiler) {
        Function<String, Descriptor> resolver = name -> {
            Descriptor held = own.message(name);
            if (held != null) {
                return held;
            }
            Held registered = holder(name);
            return registered == null ? null : registered.type();
        };
        String sourceType = sourceType(transform);
        String outputType = outputType(transform);
        if (resolver.apply(sourceType) == null) {
            throw CatalogErrors.precondition("source_type " + sourceType + " is not a registered type");
        }
        if (resolver.apply(outputType) == null) {
            throw CatalogErrors.precondition("output_kind.payload_type " + outputType
                    + " is neither in the definition's types nor a registered type");
        }
        return checked(() -> compiler.apply(transform, resolver));
    }

    /** A message type a registered producer holds, with the fingerprint of the set it is in. */
    private record Held(Descriptor type, String schemaFingerprint) {
    }

    /** The message type of a name as a registered connector, hook or transform holds it; null when none does. */
    private Held holder(String name) {
        for (ConnectorRegistration connector : all(CONNECTORS, ConnectorRegistration.parser())) {
            Descriptor type = types(connector.getSchemaFingerprint()).message(name);
            if (type != null) {
                return new Held(type, connector.getSchemaFingerprint());
            }
        }
        for (HookRegistration hook : all(HOOKS, HookRegistration.parser())) {
            Descriptor type = types(hook.getTypes()).message(name);
            if (type != null) {
                return new Held(type, Schemas.fingerprint(hook.getTypes()));
            }
        }
        for (Transform transform : all(TRANSFORMS, Transform.parser())) {
            Descriptor type = types(definitionTypes(transform)).message(name);
            if (type != null) {
                return new Held(type, transform.getSchemaFingerprint());
            }
        }
        return null;
    }

    private void declare(String connectorId, String endpoint, List<HookRegistration> hooks, long position) {
        Set<String> kept = new HashSet<>();
        for (HookRegistration declared : hooks) {
            String id = declared.getHookId();
            kept.add(id);
            if (store.get(HOOKS, id) != null && !connectorId.equals(text(HOOK_OWNERS, id))) {
                throw CatalogErrors.exists("hook " + id + ", which connector " + connectorId
                        + " declares, is registered already");
            }
            claim(id, HOOK);
            putHook(declared.getEndpoint().isEmpty() ? declared.toBuilder().setEndpoint(endpoint).build() : declared,
                    position);
            store.put(HOOK_OWNERS, id, connectorId.getBytes(StandardCharsets.UTF_8));
            store.put(DECLARED_HOOKS, connectorId + ":" + id, NOTHING);
        }
        for (String before : under(DECLARED_HOOKS, connectorId + ":")) {
            if (!kept.contains(before)) {
                dropHook(before);
                store.delete(DECLARED_HOOKS, connectorId + ":" + before);
            }
        }
    }

    /** The ledger position POST hooks registered now start after; 0 when none of the hooks needs one. */
    private long startPosition(List<HookRegistration> hooks) {
        return hooks.stream().anyMatch(hook -> hook.getPhase() == HookPhase.HOOK_PHASE_POST && !hook.getBackfill())
                ? ledger(ledger::take) : 0;
    }

    /**
     * Stores a hook with its start_position: the stored one while a POST
     * hook keeps its version, otherwise the position given, or 0 with backfill.
     */
    private HookRegistration putHook(HookRegistration sent, long position) {
        HookRegistration before = read(HOOKS, sent.getHookId(), HookRegistration.parser());
        boolean kept = before != null && before.getPhase() == sent.getPhase()
                && before.getVersion().equals(sent.getVersion());
        long start = kept ? before.getStartPosition() : sent.getBackfill() ? 0 : position;
        HookRegistration hook = sent.toBuilder()
                .setStartPosition(sent.getPhase() == HookPhase.HOOK_PHASE_POST ? start : 0).build();
        if (before != null) {
            store.delete(HOOK_ORDER, orderKey(before));
        }
        store.put(HOOKS, hook.getHookId(), hook.toByteArray());
        store.put(HOOK_ORDER, orderKey(hook), hook.getHookId().getBytes(StandardCharsets.UTF_8));
        if (hook.getTypes().getFileCount() > 0) {
            retain(hook.getTypes());
        }
        return hook;
    }

    private void dropHook(String id) {
        HookRegistration hook = read(HOOKS, id, HookRegistration.parser());
        if (hook != null) {
            store.delete(HOOK_ORDER, orderKey(hook));
        }
        store.delete(HOOKS, id);
        store.delete(HOOK_OWNERS, id);
        store.delete(IDS, id);
    }

    private static String orderKey(HookRegistration hook) {
        return String.format("%02d%d%010d%s", hook.getActionValue(), hook.getPhaseValue(),
                hook.getOrder() - (long) Integer.MIN_VALUE, hook.getHookId());
    }

    private SinkBinding bind(String id, PutSinkBindingRequest request, long start, boolean write) {
        SinkBinding sent = request.getBinding();
        String sinkId = required(sent.getSinkId(), "binding.sink_id");
        SinkRegistration sink = read(SINKS, sinkId, SinkRegistration.parser());
        if (sink == null) {
            throw CatalogErrors.notFound("sink " + sinkId);
        }
        SinkBinding before = read(BINDINGS, id, SinkBinding.parser());
        if (before != null && (!before.getSinkId().equals(sinkId)
                || !before.getConnectionId().equals(sent.getConnectionId()))) {
            throw CatalogErrors.invalid("binding " + id + " keeps its sink and its connection; put a new binding");
        }
        if (!sent.getConnectionId().isEmpty() && store.get(CONNECTIONS, sent.getConnectionId()) == null) {
            throw CatalogErrors.notFound("connection " + sent.getConnectionId());
        }
        if (sent.getKindsList().contains("")) {
            throw CatalogErrors.invalid("binding.kinds holds an empty name");
        }
        if (sent.hasDeliveryTimeout() && (sent.getDeliveryTimeout().getSeconds() < 0
                || sent.getDeliveryTimeout().getNanos() < 0
                || sent.getDeliveryTimeout().getSeconds() == 0 && sent.getDeliveryTimeout().getNanos() == 0)) {
            throw CatalogErrors.invalid("binding.delivery_timeout must be longer than zero");
        }
        Types types = types(sink.getSchemaFingerprint());
        String owner = "sink " + sinkId;
        SinkBinding.Builder stored = SinkBinding.newBuilder()
                .setBindingId(id)
                .setSinkId(sinkId)
                .setConnectionId(sent.getConnectionId())
                .addAllKinds(sent.getKindsList())
                .setResolveAccess(before != null ? before.getResolveAccess() : sent.getResolveAccess())
                .setBackfill(before != null ? before.getBackfill() : sent.getBackfill())
                .setStartPosition(before != null ? before.getStartPosition() : start);
        if (sent.hasDeliveryTimeout()) {
            stored.setDeliveryTimeout(sent.getDeliveryTimeout());
        }
        if (sent.hasSettings()) {
            stored.setSettings(settings(sent.getSettings(), sink.getSink().getSettingsType(), types,
                    "binding.settings", owner));
        }
        DynamicMessage secrets = secrets("binding:" + id, sent.hasSecrets() ? sent.getSecrets() : null,
                request.getClearSecretsList(), sink.getSink().getSecretsType(), types, "binding.secrets", owner);
        if (secrets != null) {
            stored.addAllStoredSecrets(Typed.set(secrets));
        }
        SinkBinding binding = stored.build();
        if (write) {
            keep("binding:" + id, secrets);
            store.put(BINDINGS, id, binding.toByteArray());
            store.put(SINK_BINDINGS, sinkId + ":" + id, NOTHING);
            if (!binding.getConnectionId().isEmpty()) {
                store.put(CONNECTION_BINDINGS, binding.getConnectionId() + ":" + id, NOTHING);
            }
        }
        return binding;
    }

    private void dropBinding(SinkBinding binding) {
        String id = binding.getBindingId();
        store.delete(BINDINGS, id);
        store.delete(SINK_BINDINGS, binding.getSinkId() + ":" + id);
        if (!binding.getConnectionId().isEmpty()) {
            store.delete(CONNECTION_BINDINGS, binding.getConnectionId() + ":" + id);
        }
        store.delete(SECRETS, "binding:" + id);
    }

    private Connection connection(String id) {
        Connection connection = read(CONNECTIONS, id, Connection.parser());
        if (connection == null) {
            throw CatalogErrors.notFound("connection " + id);
        }
        return connection;
    }

    private static Any settings(Any sent, String type, Types types, String field, String owner) {
        if (type.isEmpty()) {
            throw CatalogErrors.invalid(owner + " takes no settings");
        }
        checked(() -> Typed.parse(sent, types.message(type), field));
        return sent;
    }

    private static Any patch(Connection.Builder stored, Connection sent, List<String> paths, String type,
            Types types, String owner) {
        if (type.isEmpty()) {
            throw CatalogErrors.invalid(owner + " takes no settings");
        }
        Descriptor descriptor = types.message(type);
        for (String path : paths) {
            if (!FieldMaskUtil.isValid(descriptor, path)) {
                throw CatalogErrors.invalid("update_mask path settings." + path + " is not a field of " + type);
            }
        }
        DynamicMessage source = sent.hasSettings()
                ? checked(() -> Typed.parse(sent.getSettings(), descriptor, "connection.settings"))
                : DynamicMessage.getDefaultInstance(descriptor);
        DynamicMessage.Builder target = DynamicMessage.newBuilder(descriptor);
        if (stored.hasSettings()) {
            if (!Typed.name(stored.getSettings()).equals(type)) {
                throw CatalogErrors.precondition("the stored settings are a " + Typed.name(stored.getSettings())
                        + " and the connector now takes a " + type + "; send the whole settings");
            }
            target = Typed.stored(stored.getSettings(), descriptor);
        }
        FieldMaskUtil.merge(FieldMask.newBuilder().addAllPaths(paths).build(), source, target, REPLACE);
        return Typed.pack(target.build());
    }

    private DynamicMessage secrets(String key, Any sent, List<String> clear, String type, Types types,
            String field, String owner) {
        if (type.isEmpty()) {
            if (sent != null || !clear.isEmpty()) {
                throw CatalogErrors.invalid(owner + " takes no secrets");
            }
            return null;
        }
        Descriptor descriptor = types.message(type);
        DynamicMessage.Builder merged = DynamicMessage.newBuilder(descriptor);
        Any held = secret(key);
        if (held != null && Typed.name(held).equals(type)) {
            merged = Typed.stored(held, descriptor);
        }
        DynamicMessage update = sent == null
                ? DynamicMessage.getDefaultInstance(descriptor)
                : checked(() -> Typed.parse(sent, descriptor, field));
        for (String name : clear) {
            FieldDescriptor cleared = descriptor.findFieldByName(name);
            if (cleared == null) {
                throw CatalogErrors.invalid("clear_secrets names " + name + ", which is not a field of " + type);
            }
            if (update.getAllFields().containsKey(cleared)) {
                throw CatalogErrors.invalid("secret " + name + " is both sent and cleared");
            }
            merged.clearField(cleared);
        }
        for (Map.Entry<FieldDescriptor, Object> entry : update.getAllFields().entrySet()) {
            merged.setField(entry.getKey(), entry.getValue());
        }
        return merged.build();
    }

    private void keep(String key, DynamicMessage secrets) {
        if (secrets == null || secrets.getAllFields().isEmpty()) {
            store.delete(SECRETS, key);
        } else {
            store.put(SECRETS, key, seal.seal(Typed.pack(secrets).toByteArray()));
        }
    }

    private Any secret(String key) {
        byte[] sealed = store.get(SECRETS, key);
        return sealed == null ? null : parse(Any.parser(), seal.open(sealed));
    }

    private static String sourceType(Transform transform) {
        return transform.getDefinitionCase() == Transform.DefinitionCase.MAPPING
                ? transform.getMapping().getSourceType()
                : transform.getProjection().getSourceType();
    }

    private static String outputType(Transform transform) {
        return transform.getDefinitionCase() == Transform.DefinitionCase.MAPPING
                ? transform.getMapping().getOutputKind().getPayloadType()
                : transform.getProjection().getOutputKind().getPayloadType();
    }

    private static FileDescriptorSet definitionTypes(Transform transform) {
        return transform.getDefinitionCase() == Transform.DefinitionCase.MAPPING
                ? transform.getMapping().getTypes()
                : transform.getProjection().getTypes();
    }

    private String text(String table, String key) {
        byte[] value = store.get(table, key);
        return value == null ? null : new String(value, StandardCharsets.UTF_8);
    }

    private <T> T read(String table, String key, Parser<T> parser) {
        byte[] value = store.get(table, key);
        return value == null ? null : parse(parser, value);
    }

    private static <T> T parse(Parser<T> parser, byte[] value) {
        try {
            return parser.parseFrom(value);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("a stored catalog row does not parse", e);
        }
    }

    private <T> List<T> all(String table, Parser<T> parser) {
        List<T> rows = new ArrayList<>();
        String cursor = "";
        while (true) {
            List<CatalogStore.Entry> batch = store.after(table, cursor, SCAN);
            for (CatalogStore.Entry entry : batch) {
                rows.add(parse(parser, entry.value()));
                cursor = entry.key();
            }
            if (batch.size() < SCAN) {
                return rows;
            }
        }
    }

    private List<String> under(String table, String prefix) {
        List<String> rest = new ArrayList<>();
        String cursor = prefix;
        while (true) {
            List<CatalogStore.Entry> batch = store.after(table, cursor, SCAN);
            for (CatalogStore.Entry entry : batch) {
                if (!entry.key().startsWith(prefix)) {
                    return rest;
                }
                rest.add(entry.key().substring(prefix.length()));
                cursor = entry.key();
            }
            if (batch.size() < SCAN) {
                return rest;
            }
        }
    }

    private <T> Paged<T> page(String table, int pageSize, String token, Function<CatalogStore.Entry, T> load,
            Predicate<T> keep) {
        if (pageSize < 0) {
            throw CatalogErrors.invalid("page_size must not be negative");
        }
        int size = pageSize == 0 ? DEFAULT_PAGE : Math.min(pageSize, LARGEST_PAGE);
        String cursor = "";
        if (!token.isEmpty()) {
            try {
                cursor = new String(Base64.getUrlDecoder().decode(token), StandardCharsets.UTF_8);
            } catch (IllegalArgumentException e) {
                throw CatalogErrors.invalid("page_token is not one this service gave");
            }
        }
        List<T> items = new ArrayList<>();
        String last = "";
        while (true) {
            List<CatalogStore.Entry> batch = store.after(table, cursor, SCAN);
            for (CatalogStore.Entry entry : batch) {
                cursor = entry.key();
                T item = load.apply(entry);
                if (!keep.test(item)) {
                    continue;
                }
                if (items.size() == size) {
                    return new Paged<>(items, Base64.getUrlEncoder().withoutPadding()
                            .encodeToString(last.getBytes(StandardCharsets.UTF_8)));
                }
                items.add(item);
                last = entry.key();
            }
            if (batch.size() < SCAN) {
                return new Paged<>(items, "");
            }
        }
    }
}
