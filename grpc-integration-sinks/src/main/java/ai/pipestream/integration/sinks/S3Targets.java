package ai.pipestream.integration.sinks;

import ai.pipestream.integration.sinks.v1.S3SinkSecrets;
import ai.pipestream.integration.sinks.v1.S3SinkSettings;
import ai.pipestream.integration.v1.SinkDescriptor;
import ai.pipestream.output.s3.S3OutputStore;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import io.grpc.Status;
import java.net.URI;
import java.net.URISyntaxException;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.model.S3Exception;

/** The S3 sink's store: a bucket on AWS or an S3-compatible store. */
final class S3Targets implements OutputTargets {

    /** The sink id. */
    static final String SINK_ID = "s3";

    @Override
    public SinkDescriptor descriptor() {
        return SinkDescriptors.of(SINK_ID, "Amazon S3", S3SinkSettings.getDescriptor(), S3SinkSecrets.getDescriptor());
    }

    @Override
    public OutputTarget open(Any settings, Any secrets) throws SinkFailure {
        S3SinkSettings config = unpack(settings, S3SinkSettings.class, "settings");
        S3SinkSecrets keys = secrets.equals(Any.getDefaultInstance()) ? S3SinkSecrets.getDefaultInstance()
                : unpack(secrets, S3SinkSecrets.class, "secrets");
        if (config.getBucket().isBlank()) {
            throw SinkFailure.invalid("settings.bucket is required");
        }
        int partBytes = partBytes(config.getPartSizeBytes());
        S3ClientBuilder client = S3Client.builder().forcePathStyle(config.getPathStyle());
        if (!config.getRegion().isBlank()) {
            client.region(Region.of(config.getRegion()));
        }
        if (!config.getEndpoint().isBlank()) {
            client.endpointOverride(endpoint(config.getEndpoint()));
        }
        if (!keys.getAccessKeyId().isEmpty()) {
            client.credentialsProvider(StaticCredentialsProvider.create(credentials(keys)));
        }
        try {
            return new OutputTarget(new S3OutputStore(client.build(), config.getBucket(), "", partBytes),
                    config.getPrefix());
        } catch (SdkClientException e) {
            throw SinkFailure.invalid("the S3 client cannot be built: " + e.getMessage());
        }
    }

    private static int partBytes(long value) throws SinkFailure {
        if (value == 0) {
            return S3OutputStore.DEFAULT_PART_BYTES;
        }
        if (value < S3OutputStore.MIN_PART_BYTES || value > Integer.MAX_VALUE) {
            throw SinkFailure.invalid("settings.part_size_bytes must be from " + S3OutputStore.MIN_PART_BYTES + " to "
                    + Integer.MAX_VALUE);
        }
        return (int) value;
    }

    private static <T extends Message> T unpack(Any any, Class<T> type, String field)
            throws SinkFailure {
        try {
            return any.unpack(type);
        } catch (InvalidProtocolBufferException e) {
            throw SinkFailure.invalid(field + " are not a " + type.getSimpleName());
        }
    }

    private static URI endpoint(String value) throws SinkFailure {
        try {
            URI uri = new URI(value);
            if (!"http".equals(uri.getScheme()) && !"https".equals(uri.getScheme())) {
                throw SinkFailure.invalid("settings.endpoint must be an http or https URL");
            }
            return uri;
        } catch (URISyntaxException e) {
            throw SinkFailure.invalid("settings.endpoint is not a URL: " + e.getMessage());
        }
    }

    private static AwsCredentials credentials(S3SinkSecrets keys) throws SinkFailure {
        if (keys.getSecretAccessKey().isEmpty()) {
            throw SinkFailure.invalid("secrets.secret_access_key is required with access_key_id");
        }
        return keys.getSessionToken().isEmpty()
                ? AwsBasicCredentials.create(keys.getAccessKeyId(), keys.getSecretAccessKey())
                : AwsSessionCredentials.create(keys.getAccessKeyId(), keys.getSecretAccessKey(),
                        keys.getSessionToken());
    }

    @Override
    public Status status(Exception failure) {
        if (failure instanceof S3Exception s3) {
            int code = s3.statusCode();
            if (code == 429 || code >= 500) {
                return Status.UNAVAILABLE.withDescription(s3.getMessage()).withCause(failure);
            }
            if (code == 401 || code == 403) {
                return Status.PERMISSION_DENIED.withDescription(s3.getMessage()).withCause(failure);
            }
            return Status.FAILED_PRECONDITION.withDescription(s3.getMessage()).withCause(failure);
        }
        if (failure instanceof SdkException sdk && !sdk.retryable() && !(sdk instanceof SdkClientException)) {
            return Status.FAILED_PRECONDITION.withDescription(sdk.getMessage()).withCause(failure);
        }
        return Status.UNAVAILABLE.withDescription(SinkFailure.describe(failure)).withCause(failure);
    }
}
