package ai.pipestream.integration.sinks;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.integration.sinks.v1.S3SinkSecrets;
import ai.pipestream.integration.sinks.v1.S3SinkSettings;
import ai.pipestream.output.s3.S3OutputStore;
import com.google.protobuf.Any;
import io.grpc.Status;
import java.io.IOException;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.s3.model.S3Exception;

/** How the S3 sink opens a binding's bucket and answers failures. */
class S3TargetsTest {

    private final S3Targets targets = new S3Targets();
    private final S3SinkSettings settings = S3SinkSettings.newBuilder().setBucket("exports").setRegion("us-east-2")
            .setEndpoint("http://localhost:9000").setPathStyle(true).setPrefix("p").build();

    @Test
    void aBucketWithKeysOpensAndKeepsItsPrefix() throws Exception {
        try (OutputTarget target = targets.open(Any.pack(settings), Any.pack(S3SinkSecrets.newBuilder()
                .setAccessKeyId("id").setSecretAccessKey("key").build()))) {
            assertThat(target.prefix()).isEqualTo("p");
            assertThat(target.store()).isInstanceOf(S3OutputStore.class);
        }
    }

    @Test
    void settingsTheSinkCannotUseAreInvalid() {
        assertThatThrownBy(() -> targets.open(Any.pack(settings.toBuilder().clearBucket().build()),
                Any.getDefaultInstance())).isInstanceOf(SinkFailure.class).hasMessageContaining("bucket");
        assertThatThrownBy(() -> targets.open(Any.pack(settings.toBuilder().setEndpoint("ftp://x").build()),
                Any.getDefaultInstance())).isInstanceOf(SinkFailure.class).hasMessageContaining("endpoint");
        assertThatThrownBy(() -> targets.open(Any.pack(settings),
                Any.pack(S3SinkSecrets.newBuilder().setAccessKeyId("id").build())))
                .isInstanceOf(SinkFailure.class).hasMessageContaining("secret_access_key");
        for (long part : new long[] {-1, S3OutputStore.MIN_PART_BYTES - 1L, Integer.MAX_VALUE + 1L}) {
            assertThatThrownBy(() -> targets.open(Any.pack(settings.toBuilder().setPartSizeBytes(part).build()),
                    Any.getDefaultInstance())).as("%s bytes per part", part)
                    .isInstanceOfSatisfying(SinkFailure.class, failure -> assertThat(failure.status().getCode())
                            .isEqualTo(Status.Code.INVALID_ARGUMENT)).hasMessageContaining("part_size_bytes");
        }
    }

    @Test
    void partsHaveTheSizeTheSettingsName() throws Exception {
        assertThat(partBytes(settings)).isEqualTo(S3OutputStore.DEFAULT_PART_BYTES);
        assertThat(partBytes(settings.toBuilder().setPartSizeBytes(64L << 20).build())).isEqualTo(64 << 20);
    }

    private int partBytes(S3SinkSettings config) throws Exception {
        try (OutputTarget target = targets.open(Any.pack(config), Any.getDefaultInstance())) {
            return ((S3OutputStore) target.store()).partBytes();
        }
    }

    @Test
    void onlyAnObjectS3RefusesFailsForGood() {
        for (int status : new int[] {301, 401, 403, 404, 409, 429, 500, 503}) {
            assertThat(code(s3(status, "Any"))).as("status %s", status).isEqualTo(Status.Code.UNAVAILABLE);
        }
        assertThat(code(s3(400, "ExpiredToken"))).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(code(s3(400, "RequestTimeout"))).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(code(SdkClientException.create("connection refused"))).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(code(s3(400, "KeyTooLongError"))).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(code(S3Exception.builder().statusCode(400).build())).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(code(s3(413, "EntityTooLarge"))).isEqualTo(Status.Code.FAILED_PRECONDITION);
    }

    private static Exception s3(int status, String code) {
        return S3Exception.builder().statusCode(status).awsErrorDetails(AwsErrorDetails.builder().errorCode(code)
                .build()).message(code).build();
    }

    @Test
    void aFailureOfTheClientIsDescribedWithoutItsPackageOrCause() {
        assertThat(targets.status(SdkClientException.create("connection refused", new IOException("reset")))
                .getDescription()).isEqualTo("SdkClientException: connection refused");
    }

    private Status.Code code(Exception failure) {
        return targets.status(failure).getCode();
    }
}
