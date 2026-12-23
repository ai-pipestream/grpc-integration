package ai.pipestream.integration.sinks;

import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.sinks.v1.OkfSinkSecrets;
import ai.pipestream.integration.sinks.v1.OkfSinkSettings;
import ai.pipestream.integration.sinks.v1.S3SinkSecrets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** When bundles are due, by a clock moved by hand. */
class BundleScheduleTest {

    private static final BundleSchedule.Timing TIMING = new BundleSchedule.Timing(Duration.ofSeconds(30),
            Duration.ofSeconds(300), Duration.ofSeconds(10), Duration.ofSeconds(60), Duration.ZERO);
    private static final OkfBundleId ONE = new OkfBundleId("b", "c", "1");
    private static final OkfBundleId TWO = new OkfBundleId("b", "c", "2");
    private static final OkfBinding BINDING = new OkfBinding(OkfSinkSettings.getDefaultInstance(),
            OkfSinkSecrets.getDefaultInstance());

    private final BundleSchedule schedule = new BundleSchedule();
    private Instant now = Instant.parse("2026-12-16T12:00:00Z");

    private void changed(OkfBundleId bundle) {
        schedule.changed(bundle, BINDING, TIMING, now);
    }

    private List<OkfBundleId> after(long seconds) {
        now = now.plusSeconds(seconds);
        return schedule.take(now);
    }

    @Test
    void aBundleIsDueOnceItsChangesAreQuiet() {
        changed(ONE);
        assertThat(after(20)).isEmpty();
        changed(ONE);

        assertThat(after(29)).isEmpty();
        assertThat(after(1)).containsExactly(ONE);
    }

    @Test
    void aBundleWhoseChangesKeepComingIsDueAfterTheLongestDelay() {
        for (int i = 0; i < 15; i++) {
            changed(ONE);
            assertThat(after(i == 14 ? 19 : 20)).isEmpty();
        }

        assertThat(after(1)).containsExactly(ONE);
    }

    @Test
    void aBundleBeingWrittenIsNotHandedOutAgainAndItsChangesWait() {
        changed(ONE);
        assertThat(after(30)).containsExactly(ONE);
        changed(ONE);
        assertThat(after(1000)).isEmpty();

        schedule.written(ONE, null);

        assertThat(after(0)).containsExactly(ONE);
        schedule.written(ONE, null);
        assertThat(after(1000)).isEmpty();
    }

    @Test
    void aFailingBundleWaitsTwiceAsLongEachTimeUpToTheCeiling() {
        changed(ONE);
        after(30);
        List<Long> waits = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            long wait = schedule.failed(ONE, now).toSeconds();
            waits.add(wait);
            changed(ONE);
            assertThat(after(wait - 1)).as("a second before the wait of %s ends", wait).isEmpty();
            assertThat(after(1)).containsExactly(ONE);
        }

        assertThat(waits).containsExactly(10L, 20L, 40L, 60L, 60L, 60L);
    }

    @Test
    void aSuccessStartsTheWaitsOver() {
        changed(ONE);
        after(30);
        assertThat(schedule.failed(ONE, now)).hasSeconds(10);
        after(10);
        assertThat(schedule.failed(ONE, now)).hasSeconds(20);
        assertThat(after(20)).containsExactly(ONE);
        schedule.written(ONE, null);

        changed(ONE);
        assertThat(after(30)).containsExactly(ONE);
        assertThat(schedule.failed(ONE, now)).hasSeconds(10);
    }

    @Test
    void aFailingBundleDelaysNoOther() {
        changed(ONE);
        after(30);
        schedule.failed(ONE, now);
        after(10);
        schedule.failed(ONE, now);
        changed(TWO);

        assertThat(after(20)).containsExactly(ONE);
        assertThat(after(10)).containsExactly(TWO);
    }

    @Test
    void aChangeWithOtherSettingsOrSecretsEndsTheWait() {
        changed(ONE);
        after(30);
        schedule.failed(ONE, now);
        after(10);
        schedule.failed(ONE, now);
        schedule.changed(ONE, new OkfBinding(BINDING.settings(), OkfSinkSecrets.newBuilder()
                .setS3(S3SinkSecrets.newBuilder().setAccessKeyId("rotated")).build()), TIMING, now);

        assertThat(after(19)).isEmpty();
        assertThat(after(11)).containsExactly(ONE);
        assertThat(schedule.failed(ONE, now)).hasSeconds(10);
    }

    @Test
    void aBundleFoundUnwrittenIsDueAtOnce() {
        schedule.found(ONE, BINDING, TIMING, now);

        assertThat(after(0)).containsExactly(ONE);
        schedule.written(ONE, null);
        assertThat(after(1000)).isEmpty();
    }

    @Test
    void aBundleWhoseArchivesWaitIsDueOnceTheyMayBeWritten() {
        changed(ONE);
        assertThat(after(30)).containsExactly(ONE);
        schedule.written(ONE, now.plusSeconds(100));

        assertThat(after(99)).isEmpty();
        assertThat(after(1)).containsExactly(ONE);
        assertThat(after(1000)).as("being written").isEmpty();
        schedule.written(ONE, null);
        assertThat(after(1000)).isEmpty();
    }

    @Test
    void changesOfABundleWhoseArchivesWaitAreDueAsAnyOther() {
        changed(ONE);
        after(30);
        schedule.written(ONE, now.plusSeconds(100));
        changed(ONE);
        assertThat(after(29)).isEmpty();
        assertThat(after(1)).as("before the archives").containsExactly(ONE);
        schedule.written(ONE, now.plusSeconds(70));
        now = now.plusSeconds(60);
        changed(ONE);

        assertThat(after(29)).as("the archives may be written, the changes are not quiet").isEmpty();
        assertThat(after(1)).containsExactly(ONE);
    }

    @Test
    void archivesThatFailWaitAsAnyFailedWrite() {
        changed(ONE);
        after(30);
        schedule.written(ONE, now.plusSeconds(100));
        assertThat(after(100)).containsExactly(ONE);

        assertThat(schedule.failed(ONE, now)).hasSeconds(10);
        assertThat(after(9)).isEmpty();
        assertThat(after(1)).containsExactly(ONE);
        assertThat(schedule.failed(ONE, now)).hasSeconds(20);
    }
}
