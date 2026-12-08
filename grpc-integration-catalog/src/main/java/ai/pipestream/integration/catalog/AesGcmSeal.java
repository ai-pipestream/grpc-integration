package ai.pipestream.integration.catalog;

import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

/**
 * Seals secrets with AES-256-GCM under one key. A sealed value is a fresh
 * 12-byte nonce followed by the ciphertext and its tag.
 */
public final class AesGcmSeal implements SecretSeal {

    private static final int KEY_BYTES = 32;
    private static final int NONCE_BYTES = 12;
    private static final int TAG_BITS = 128;

    private final SecretKeySpec key;
    private final SecureRandom random = new SecureRandom();

    private AesGcmSeal(byte[] key) {
        this.key = new SecretKeySpec(key, "AES");
    }

    /**
     * Creates a seal from a base64 key.
     *
     * @param base64Key 32 random bytes, base64-encoded
     * @return the seal
     * @throws IllegalArgumentException when the value is not base64 of 32 bytes
     */
    public static AesGcmSeal fromBase64(String base64Key) {
        byte[] key = Base64.getDecoder().decode(base64Key.strip());
        try {
            if (key.length != KEY_BYTES) {
                throw new IllegalArgumentException("the secret key must be 32 bytes, base64-encoded");
            }
            return new AesGcmSeal(key);
        } finally {
            Arrays.fill(key, (byte) 0);
        }
    }

    @Override
    public byte[] seal(byte[] secret) {
        try {
            byte[] nonce = new byte[NONCE_BYTES];
            random.nextBytes(nonce);
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, key, new GCMParameterSpec(TAG_BITS, nonce));
            byte[] sealed = Arrays.copyOf(nonce, NONCE_BYTES + cipher.getOutputSize(secret.length));
            cipher.doFinal(secret, 0, secret.length, sealed, NONCE_BYTES);
            return sealed;
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("a secret could not be sealed", e);
        }
    }

    @Override
    public byte[] open(byte[] sealed) {
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(TAG_BITS, sealed, 0, NONCE_BYTES));
            return cipher.doFinal(sealed, NONCE_BYTES, sealed.length - NONCE_BYTES);
        } catch (GeneralSecurityException | RuntimeException e) {
            throw new IllegalStateException(
                    "a stored secret could not be opened; it was sealed with another key or changed", e);
        }
    }
}
