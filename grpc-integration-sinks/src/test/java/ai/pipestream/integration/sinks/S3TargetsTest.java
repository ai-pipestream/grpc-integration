package ai.pipestream.integration.sinks;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.integration.sinks.v1.S3SinkSecrets;
import ai.pipestream.integration.sinks.v1.S3SinkSettings;
import ai.pipestream.output.s3.S3OutputStore;
import com.google.protobuf.Any;
import io.grpc.Status;
import org.junit.jupiter.api.Test;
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
    }

    @Test
    void throttlingServerErrorsAndNetworkFailuresAreUnavailableAndTheRestFailForGood() {
        assertThat(code(S3Exception.builder().statusCode(503).message("slow down").build()))
                .isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(code(S3Exception.builder().statusCode(429).build())).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(code(SdkClientException.create("connection refused"))).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(code(S3Exception.builder().statusCode(403).message("denied").build()))
                .isEqualTo(Status.Code.PERMISSION_DENIED);
        assertThat(code(S3Exception.builder().statusCode(404).message("NoSuchBucket").build()))
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
    }

    private Status.Code code(Exception failure) {
        return targets.status(failure).getCode();
    }
}
