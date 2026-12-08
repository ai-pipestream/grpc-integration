package ai.pipestream.integration.catalog;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Sealing secrets with AES-256-GCM. */
class AesGcmSealTest {

    private static String key(int fill) {
        byte[] key = new byte[32];
        java.util.Arrays.fill(key, (byte) fill);
        return Base64.getEncoder().encodeToString(key);
    }

    @Test
    void aSealedSecretOpensToWhatWasSealedAndDoesNotShowIt() {
        AesGcmSeal seal = AesGcmSeal.fromBase64(key(7));
        byte[] secret = "token-123456".getBytes(StandardCharsets.UTF_8);

        byte[] sealed = seal.seal(secret);

        assertThat(seal.open(sealed)).isEqualTo(secret);
        assertThat(new String(sealed, StandardCharsets.ISO_8859_1)).doesNotContain("token-123456");
        assertThat(sealed).hasSize(12 + secret.length + 16);
        assertThat(seal.open(seal.seal(new byte[0]))).isEmpty();
    }

    @Test
    void theSameSecretSealsDifferentlyEachTime() {
        AesGcmSeal seal = AesGcmSeal.fromBase64(key(7));
        byte[] secret = "token".getBytes(StandardCharsets.UTF_8);

        assertThat(seal.seal(secret)).isNotEqualTo(seal.seal(secret));
    }

    @Test
    void aSecretSealedWithAnotherKeyOrChangedDoesNotOpen() {
        byte[] sealed = AesGcmSeal.fromBase64(key(7)).seal("token".getBytes(StandardCharsets.UTF_8));
        byte[] changed = sealed.clone();
        changed[changed.length - 1] ^= 1;

        assertThatThrownBy(() -> AesGcmSeal.fromBase64(key(8)).open(sealed))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> AesGcmSeal.fromBase64(key(7)).open(changed))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> AesGcmSeal.fromBase64(key(7)).open(new byte[5]))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void aKeyMustBeThirtyTwoBytesOfBase64() {
        assertThatThrownBy(() -> AesGcmSeal.fromBase64(Base64.getEncoder().encodeToString(new byte[16])))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AesGcmSeal.fromBase64("not base64 !")).isInstanceOf(IllegalArgumentException.class);
        assertThat(AesGcmSeal.fromBase64("  " + key(1) + "\n").seal(new byte[1])).hasSize(29);
    }
}
