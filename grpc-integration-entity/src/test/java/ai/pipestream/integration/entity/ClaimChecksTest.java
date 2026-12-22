package ai.pipestream.integration.entity;

import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import com.google.protobuf.UnknownFieldSet;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import org.junit.jupiter.api.Test;

/** The form of the core's claim checks and what is refused as one. */
class ClaimChecksTest {

    private static final EntityRevision REVISION = EntityRevision.newBuilder().setRef(EntityRef.newBuilder()
            .setConnectorId("fake").setConnectionId("conn-1").setKind("file").setNativeId("drive:42/\u00e9t\u00e9.pdf"))
            .setRevisionId("7:etag").build();
    private static final String CLAIM_CHECK = ClaimChecks.mint(REVISION.getRef(), REVISION.getRevisionId());

    private static String encoded(byte[] bytes) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    @Test
    void aClaimCheckIsThePrefixAndTheEncodedRevisionAndNamesItAgain() {
        assertThat(CLAIM_CHECK).isEqualTo("cc1." + encoded(REVISION.toByteArray()));
        assertThat(ClaimChecks.parse(CLAIM_CHECK)).contains(REVISION);
    }

    @Test
    void fieldsOfTheRefTheCoreDoesNotKnowAreLeftOut() {
        EntityRef newer = REVISION.getRef().toBuilder().setUnknownFields(UnknownFieldSet.newBuilder().addField(99,
                UnknownFieldSet.Field.newBuilder().addVarint(1).build()).build()).build();

        assertThat(ClaimChecks.mint(newer, REVISION.getRevisionId())).isEqualTo(CLAIM_CHECK);
        assertThat(ClaimChecks.parse("cc1." + encoded(REVISION.toBuilder().setRef(newer).build().toByteArray())))
                .isEmpty();
    }

    @Test
    void aStringOfAnotherFormIsNoClaimCheck() {
        String body = CLAIM_CHECK.substring(ClaimChecks.PREFIX.length());
        for (String foreign : new String[] {"", "cc1.", "https://files.example/F1?token=abc", body, "cc2." + body,
                "CC1." + body, " " + CLAIM_CHECK, CLAIM_CHECK + "=", CLAIM_CHECK + "\n", CLAIM_CHECK + CLAIM_CHECK,
                "cc1." + Base64.getEncoder().encodeToString(REVISION.toByteArray()) + "==",
                "cc1." + encoded("not a revision".getBytes(StandardCharsets.UTF_8)),
                "cc1." + encoded(REVISION.toBuilder().clearRef().build().toByteArray()),
                "cc1." + encoded(REVISION.toBuilder().clearRevisionId().build().toByteArray())}) {
            assertThat(ClaimChecks.parse(foreign)).as(foreign).isEmpty();
        }
    }

    @Test
    void aTruncatedOrExtendedClaimCheckIsNone() {
        for (int length = 0; length < CLAIM_CHECK.length(); length++) {
            assertThat(ClaimChecks.parse(CLAIM_CHECK.substring(0, length))).as("%d characters", length).isEmpty();
        }
        for (String extra : new String[] {"A", "AA", "AAA", "AAAA"}) {
            assertThat(ClaimChecks.parse(CLAIM_CHECK + extra)).as(extra).isEmpty();
        }
    }

    @Test
    void anAlteredClaimCheckNeverNamesTheRevisionItWasMadeFor() {
        String alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        for (int at = 0; at < CLAIM_CHECK.length(); at++) {
            for (char other : alphabet.toCharArray()) {
                String altered = CLAIM_CHECK.substring(0, at) + other + CLAIM_CHECK.substring(at + 1);
                if (altered.equals(CLAIM_CHECK)) {
                    continue;
                }
                assertThat(ClaimChecks.parse(altered)).as(altered).satisfiesAnyOf(
                        parsed -> assertThat(parsed).isEmpty(),
                        parsed -> assertThat(parsed.orElseThrow()).isNotEqualTo(REVISION));
            }
        }
    }
}
