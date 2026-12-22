package ai.pipestream.okf.warc;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class WarcDigestTest {

    /** SHA-1("hello") as RFC 4648 base32, no padding (IA WARC-Block-Digest). */
    @Test
    void sha1OfHelloMatchesKnownDigest() {
        assertThat(WarcDigest.sha1Label(WarcDigest.sha1().digest("hello".getBytes(StandardCharsets.UTF_8))))
                .isEqualTo("sha1:VL2MMHO4YXUKFWV63YHTWSBM3GXKSQ2N");
    }

    @Test
    void base32HasNoPadding() {
        assertThat(WarcDigest.base32NoPad("hello".getBytes(StandardCharsets.US_ASCII))).isEqualTo("NBSWY3DP");
        assertThat(WarcDigest.base32NoPad("hell".getBytes(StandardCharsets.US_ASCII))).isEqualTo("NBSWY3A");
    }
}
