package ai.pipestream.integration.sinks;

import ai.pipestream.integration.sinks.v1.OkfArchives;
import ai.pipestream.integration.sinks.v1.OkfSinkSecrets;
import ai.pipestream.integration.sinks.v1.OkfSinkSettings;
import ai.pipestream.okf.KnowledgeBundle.Archive;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import java.time.Duration;
import java.util.EnumSet;
import java.util.Set;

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
     * @throws SinkFailure when they are of another type or name archives the sink does not know
     */
    static OkfBinding of(Any settings, Any secrets) throws SinkFailure {
        OkfSinkSettings config;
        try {
            config = settings.unpack(OkfSinkSettings.class);
        } catch (InvalidProtocolBufferException e) {
            throw SinkFailure.invalid("settings are not an " + OkfSinkSettings.getDescriptor().getFullName());
        }
        if (config.getArchives() == OkfArchives.UNRECOGNIZED) {
            throw SinkFailure.invalid("settings.archives is a value this sink does not know");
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
                .clearMaxRetry().clearArchives().clearArchiveInterval();
        if (place.hasS3()) {
            place.setS3(place.getS3().toBuilder().clearPathStyle().clearPartSizeBytes());
        }
        return place.build().toByteArray();
    }

    /**
     * The archives that are written.
     *
     * @return the archives, in the order they are written
     */
    Set<Archive> archives() {
        return archives(settings.getArchives());
    }

    /**
     * The archives a setting names.
     *
     * @param setting the setting
     * @return a new set of them
     */
    static Set<Archive> archives(OkfArchives setting) {
        return switch (setting) {
            case OKF_ARCHIVES_UNSPECIFIED, OKF_ARCHIVES_ZIP_AND_WARC -> EnumSet.allOf(Archive.class);
            case OKF_ARCHIVES_ZIP -> EnumSet.of(Archive.ZIP);
            case OKF_ARCHIVES_WARC -> EnumSet.of(Archive.WARC);
            case OKF_ARCHIVES_NONE -> EnumSet.noneOf(Archive.class);
            case UNRECOGNIZED -> throw new IllegalArgumentException("unknown OKF archives");
        };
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
        Duration archiveInterval = settings.hasArchiveInterval()
                ? duration("archive_interval", settings.getArchiveInterval()) : Duration.ZERO;
        if (settings.hasArchiveInterval() && archiveInterval.isZero()) {
            throw SinkFailure.invalid("settings.archive_interval must be more than zero");
        }
        return new BundleSchedule.Timing(quiet, maxDelay, firstRetry, maxRetry, archiveInterval);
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
