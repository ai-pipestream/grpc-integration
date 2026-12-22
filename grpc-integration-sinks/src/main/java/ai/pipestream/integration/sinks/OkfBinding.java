package ai.pipestream.integration.sinks;

import ai.pipestream.integration.sinks.v1.OkfSinkSecrets;
import ai.pipestream.integration.sinks.v1.OkfSinkSettings;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import java.time.Duration;

/**
 * The settings and secrets of an OKF binding.
 *
 * @param settings the settings
 * @param secrets the secrets, possibly the default instance
 */
record OkfBinding(OkfSinkSettings settings, OkfSinkSecrets secrets) {

    /** The quiet time when the settings name none. */
    static final Duration DEFAULT_QUIET = Duration.ofSeconds(30);
    /** The longest wait when the settings name none. */
    static final Duration DEFAULT_MAX_DELAY = Duration.ofMinutes(10);
    /** The first wait after a failure when the settings name none. */
    static final Duration DEFAULT_FIRST_RETRY = Duration.ofSeconds(10);
    /** The longest wait after a failure when the settings name none. */
    static final Duration DEFAULT_MAX_RETRY = Duration.ofMinutes(15);

    /** The largest {@code google.protobuf.Duration}. */
    private static final long MAX_SECONDS = 315_576_000_000L;

    /**
     * Unpacks a delivery's settings and secrets.
     *
     * @param settings an {@code OkfSinkSettings}
     * @param secrets an {@code OkfSinkSecrets}, or the default instance
     * @return the binding
     * @throws SinkFailure when they are of another type
     */
    static OkfBinding of(Any settings, Any secrets) throws SinkFailure {
        OkfSinkSettings config;
        try {
            config = settings.unpack(OkfSinkSettings.class);
        } catch (InvalidProtocolBufferException e) {
            throw SinkFailure.invalid("settings are not an " + OkfSinkSettings.getDescriptor().getFullName());
        }
        try {
            return new OkfBinding(config, secrets.equals(Any.getDefaultInstance())
                    ? OkfSinkSecrets.getDefaultInstance() : secrets.unpack(OkfSinkSecrets.class));
        } catch (InvalidProtocolBufferException e) {
            throw SinkFailure.invalid("secrets are not an " + OkfSinkSecrets.getDescriptor().getFullName());
        }
    }

    /**
     * Opens the store the binding's bundles are written to.
     *
     * @return the open store and the prefix
     * @throws SinkFailure when the settings or secrets cannot be used
     */
    OutputTarget open() throws SinkFailure {
        return switch (settings.getStoreCase()) {
            case FILESYSTEM -> new FilesystemTargets().open(Any.pack(settings.getFilesystem()),
                    Any.getDefaultInstance());
            case S3 -> new S3Targets().open(Any.pack(settings.getS3()),
                    secrets.hasS3() ? Any.pack(secrets.getS3()) : Any.getDefaultInstance());
            case STORE_NOT_SET -> throw SinkFailure.invalid("settings.store is required");
        };
    }

    /**
     * Where the bundles are written, as bytes that differ when it does.
     *
     * @return the settings with nothing but the store's place
     */
    byte[] place() {
        OkfSinkSettings.Builder place = settings.toBuilder().clearQuiet().clearMaxDelay().clearFirstRetry()
                .clearMaxRetry();
        if (place.hasS3()) {
            place.setS3(place.getS3().toBuilder().clearPathStyle().clearPartSizeBytes());
        }
        return place.build().toByteArray();
    }

    /**
     * When the bundles are written.
     *
     * @return the times, the defaults where the settings name none
     * @throws SinkFailure when a time cannot be used
     */
    BundleSchedule.Timing timing() throws SinkFailure {
        Duration quiet = settings.hasQuiet() ? duration("quiet", settings.getQuiet()) : DEFAULT_QUIET;
        Duration maxDelay = settings.hasMaxDelay() ? duration("max_delay", settings.getMaxDelay())
                : DEFAULT_MAX_DELAY;
        Duration firstRetry = settings.hasFirstRetry() ? duration("first_retry", settings.getFirstRetry())
                : DEFAULT_FIRST_RETRY;
        Duration maxRetry = settings.hasMaxRetry() ? duration("max_retry", settings.getMaxRetry())
                : DEFAULT_MAX_RETRY;
        if (firstRetry.compareTo(maxRetry) > 0) {
            if (settings.hasFirstRetry() && settings.hasMaxRetry()) {
                throw SinkFailure.invalid("settings.max_retry is shorter than settings.first_retry");
            }
            firstRetry = settings.hasFirstRetry() ? firstRetry : maxRetry;
            maxRetry = firstRetry;
        }
        if (firstRetry.isZero()) {
            throw SinkFailure.invalid("settings.first_retry and settings.max_retry must be more than zero");
        }
        return new BundleSchedule.Timing(quiet, maxDelay, firstRetry, maxRetry);
    }

    /** Names the store alone, so that no secret is logged. */
    @Override
    public String toString() {
        return "OkfBinding[" + settings.getStoreCase() + "]";
    }

    private static Duration duration(String field, com.google.protobuf.Duration value) throws SinkFailure {
        if (value.getSeconds() < 0 || value.getNanos() < 0) {
            throw SinkFailure.invalid("settings." + field + " may not be negative");
        }
        if (value.getSeconds() > MAX_SECONDS) {
            throw SinkFailure.invalid("settings." + field + " is longer than a duration can be");
        }
        return Duration.ofSeconds(value.getSeconds(), value.getNanos());
    }
}
