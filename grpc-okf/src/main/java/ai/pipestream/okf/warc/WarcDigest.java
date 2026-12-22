package ai.pipestream.okf.warc;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Locale;

/**
 * WARC digest helpers. IIPC/IA use {@code WARC-Block-Digest: sha1:} plus RFC 4648
 * base32 without padding.
 */
public final class WarcDigest {

    private WarcDigest() {
    }

    /**
     * A new SHA-1 digest.
     *
     * @return the digest
     */
    public static MessageDigest sha1() {
        try {
            return MessageDigest.getInstance("SHA-1");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-1 is required", e);
        }
    }

    /**
     * {@code sha1:} plus RFC 4648 base32, no padding, uppercase.
     *
     * @param sha1 a finished SHA-1 digest
     * @return WARC digest token
     */
    public static String sha1Label(byte[] sha1) {
        return "sha1:" + base32NoPad(sha1);
    }

    /**
     * RFC 4648 base32, no padding, uppercase.
     *
     * @param data bytes
     * @return encoded string
     */
    public static String base32NoPad(byte[] data) {
        String encoded = new Base32().encodeToString(data).replace("=", "");
        return encoded.toUpperCase(Locale.ROOT);
    }

    /** Minimal RFC 4648 base32 encoder. */
    private static final class Base32 {
        private static final char[] ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567".toCharArray();

        String encodeToString(byte[] data) {
            StringBuilder out = new StringBuilder((data.length * 8 + 4) / 5);
            int buffer = 0;
            int bitsLeft = 0;
            for (byte b : data) {
                buffer = (buffer << 8) | (b & 0xff);
                bitsLeft += 8;
                while (bitsLeft >= 5) {
                    out.append(ALPHABET[(buffer >> (bitsLeft - 5)) & 0x1f]);
                    bitsLeft -= 5;
                }
            }
            if (bitsLeft > 0) {
                out.append(ALPHABET[(buffer << (5 - bitsLeft)) & 0x1f]);
            }
            while (out.length() % 8 != 0) {
                out.append('=');
            }
            return out.toString();
        }
    }
}
