package ai.pipestream.integration.sinks;

import ai.pipestream.integration.sinks.v1.KafkaSinkSecrets;
import ai.pipestream.integration.sinks.v1.KafkaSinkSettings;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliveryAck;
import ai.pipestream.integration.v1.SinkDescriptor;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.Status;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.InvalidTimestampException;
import org.apache.kafka.common.errors.PolicyViolationException;
import org.apache.kafka.common.errors.RecordBatchTooLargeException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Sends each delivery to a Kafka topic: the key is the entity's asset id, so
 * an entity's changes stay in order on one partition, and the value is the
 * {@code SinkRecord}'s bytes. The ack's receipt is {@code topic/partition@offset}.
 * Each binding has its own idempotent producer with {@code acks=all}, which
 * sends a broker one request at a time.
 */
final class KafkaSink implements DeliverySink {

    /** The sink id. */
    static final String SINK_ID = "kafka";

    /** Producer properties the sink sets itself. */
    static final Set<String> OWN_PROPERTIES = Set.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
            ProducerConfig.ACKS_CONFIG, ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,
            ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION,
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG);

    /**
     * The largest request of a producer whose settings name no size: what a
     * broker with its default {@code socket.request.max.bytes} (100 MiB)
     * takes, less room for the request's header. The topic's
     * {@code max.message.bytes} then decides.
     */
    static final int DEFAULT_MAX_REQUEST_BYTES = (100 << 20) - (64 << 10);

    /** How Kafka's failure starts when no host of the bootstrap servers has an address. */
    private static final String UNRESOLVED = "No resolvable bootstrap urls";

    /** A binding's producer and topic. */
    private record Topic(Producer<String, byte[]> producer, String name) implements AutoCloseable {
        @Override
        public void close() {
            producer.close();
        }
    }

    private final Function<Properties, Producer<String, byte[]>> producers;
    private final BindingCache<Topic> topics = new BindingCache<>(this::open);
    private final ExecutorService sends = Executors.newVirtualThreadPerTaskExecutor();

    /** Creates a sink whose bindings get {@link KafkaProducer}s. */
    KafkaSink() {
        this(properties -> new KafkaProducer<>(properties, new StringSerializer(), new ByteArraySerializer()));
    }

    /**
     * Creates a sink with its own producers.
     *
     * @param producers makes a binding's producer from its properties
     */
    KafkaSink(Function<Properties, Producer<String, byte[]>> producers) {
        this.producers = producers;
    }

    @Override
    public SinkDescriptor descriptor() {
        return SinkDescriptors.of(SINK_ID, "Apache Kafka", KafkaSinkSettings.getDescriptor(),
                KafkaSinkSecrets.getDescriptor());
    }

    @Override
    public CompletableFuture<DeliveryAck> deliver(DeliverRequest request) {
        CompletableFuture<DeliveryAck> ack = new CompletableFuture<>();
        sends.execute(() -> {
            try {
                send(request, ack);
            } catch (SinkFailure failure) {
                ack.completeExceptionally(failure);
            } catch (KafkaException e) {
                ack.completeExceptionally(new SinkFailure(status(e)));
            } catch (RuntimeException e) {
                ack.completeExceptionally(e);
            }
        });
        return ack;
    }

    private void send(DeliverRequest request, CompletableFuture<DeliveryAck> ack) throws SinkFailure {
        if (!request.hasChange() || !request.getChange().getEntity().hasRef()) {
            throw SinkFailure.invalid("the delivery carries no entity");
        }
        Topic topic = topics.get(request.getBindingId(), request.getSettings(), request.getSecrets());
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(topic.name(),
                SinkRecords.assetId(request.getChange().getEntity().getRef()), SinkRecords.of(request).toByteArray());
        topic.producer().send(record, (metadata, failure) -> {
            if (failure == null) {
                ack.complete(DeliveryAck.newBuilder().setReceipt(metadata.topic() + "/" + metadata.partition() + "@"
                        + metadata.offset()).build());
            } else {
                ack.completeExceptionally(new SinkFailure(status(failure)));
            }
        });
    }

    private Topic open(Any settings, Any secrets) throws SinkFailure {
        KafkaSinkSettings config;
        KafkaSinkSecrets keys;
        try {
            config = settings.unpack(KafkaSinkSettings.class);
            keys = secrets.equals(Any.getDefaultInstance()) ? KafkaSinkSecrets.getDefaultInstance()
                    : secrets.unpack(KafkaSinkSecrets.class);
        } catch (InvalidProtocolBufferException e) {
            throw SinkFailure.invalid("settings or secrets are not the Kafka sink's types");
        }
        if (config.getBootstrapServers().isBlank()) {
            throw SinkFailure.invalid("settings.bootstrap_servers is required");
        }
        if (config.getTopic().isBlank()) {
            throw SinkFailure.invalid("settings.topic is required");
        }
        Properties properties = new Properties();
        put(properties, config.getPropertiesMap(), "settings");
        put(properties, keys.getPropertiesMap(), "secrets");
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getBootstrapServers());
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        // KAFKA-19880: when a partition's first request fails and the second is taken, the first never is.
        properties.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "1");
        if (!properties.containsKey(ProducerConfig.MAX_REQUEST_SIZE_CONFIG)) {
            String largest = String.valueOf(DEFAULT_MAX_REQUEST_BYTES);
            properties.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, largest);
            properties.putIfAbsent(ProducerConfig.BUFFER_MEMORY_CONFIG, largest);
        }
        try {
            return new Topic(producers.apply(properties), config.getTopic());
        } catch (KafkaException e) {
            throw notBuilt(e, keys);
        }
    }

    /** The failure of a producer that cannot be built, with its cause unless that holds a secret. */
    private static SinkFailure notBuilt(KafkaException failure, KafkaSinkSecrets keys) {
        Throwable cause = failure;
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        String reason = String.valueOf(cause.getMessage());
        if (reason.startsWith(UNRESOLVED)) {
            return new SinkFailure(Status.UNAVAILABLE.withDescription(reason).withCause(failure));
        }
        boolean secret = keys.getPropertiesMap().values().stream()
                .anyMatch(value -> !value.isEmpty() && reason.contains(value));
        return SinkFailure.invalid("the producer cannot be built: "
                + (secret ? "a property in secrets has a value Kafka does not take" : reason));
    }

    private static void put(Properties properties, Map<String, String> values, String field) throws SinkFailure {
        for (Map.Entry<String, String> value : values.entrySet()) {
            if (OWN_PROPERTIES.contains(value.getKey())) {
                throw SinkFailure.invalid(field + ".properties may not set " + value.getKey());
            }
            if (properties.containsKey(value.getKey())) {
                throw SinkFailure.invalid(value.getKey() + " is set in both settings and secrets");
            }
            properties.put(value.getKey(), value.getValue());
        }
    }

    /** A failure that is not the record's own may pass, once the broker, the topic or the user's rights are put right. */
    private static Status status(Throwable failure) {
        boolean refused = failure instanceof RecordTooLargeException
                || failure instanceof RecordBatchTooLargeException || failure instanceof InvalidRecordException
                || failure instanceof InvalidTimestampException || failure instanceof PolicyViolationException
                || failure instanceof SerializationException;
        return (refused ? Status.FAILED_PRECONDITION : Status.UNAVAILABLE)
                .withDescription(SinkFailure.describe(failure)).withCause(failure);
    }

    @Override
    public void close() {
        sends.shutdownNow();
        topics.close();
    }
}
