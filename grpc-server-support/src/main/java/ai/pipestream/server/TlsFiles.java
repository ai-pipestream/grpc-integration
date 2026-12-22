package ai.pipestream.server;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.Signature;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;

/**
 * Reads the PEM files of the TLS settings. A file that cannot be used is
 * refused with an IllegalArgumentException that names its variable and never
 * holds key material.
 */
final class TlsFiles {

    private static final String KEY_BEGIN = "-----BEGIN PRIVATE KEY-----";
    private static final String KEY_END = "-----END PRIVATE KEY-----";

    private TlsFiles() {
    }

    /**
     * The certificate chain and the private key a process presents.
     *
     * @param certVariable the variable naming the certificate file
     * @param certFile the PEM chain, the process's own certificate first
     * @param keyVariable the variable naming the key file
     * @param keyFile the PEM private key, unencrypted PKCS#8
     * @return the key managers that present them
     */
    static KeyManager[] identity(String certVariable, String certFile, String keyVariable, String keyFile) {
        List<X509Certificate> chain = certificates(certVariable, certFile);
        PublicKey certified = chain.getFirst().getPublicKey();
        PrivateKey key = privateKey(keyVariable, keyFile, certified);
        try {
            KeyStore store = empty();
            store.setKeyEntry("identity", key, new char[0], chain.toArray(new Certificate[0]));
            KeyManagerFactory managers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            managers.init(store, new char[0]);
            return managers.getKeyManagers();
        } catch (GeneralSecurityException | IOException e) {
            throw new IllegalArgumentException(certVariable + ": " + certFile
                    + " is not a certificate chain, the process's own certificate first: " + e.getMessage(), e);
        }
    }

    /**
     * The authorities whose certificates are accepted.
     *
     * @param variable the variable naming the file
     * @param file the PEM certificates
     * @return the trust managers that accept them and no others
     */
    static TrustManager[] trust(String variable, String file) {
        List<X509Certificate> authorities = certificates(variable, file);
        try {
            KeyStore store = empty();
            for (int i = 0; i < authorities.size(); i++) {
                store.setCertificateEntry("authority-" + i, authorities.get(i));
            }
            TrustManagerFactory managers =
                    TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            managers.init(store);
            return managers.getTrustManagers();
        } catch (GeneralSecurityException | IOException e) {
            throw new IllegalArgumentException(variable + ": " + file + " cannot be used: " + e.getMessage(), e);
        }
    }

    private static KeyStore empty() throws GeneralSecurityException, IOException {
        KeyStore store = KeyStore.getInstance("PKCS12");
        store.load(null, null);
        return store;
    }

    private static List<X509Certificate> certificates(String variable, String file) {
        List<X509Certificate> certificates = new ArrayList<>();
        try {
            for (Certificate certificate : CertificateFactory.getInstance("X.509")
                    .generateCertificates(new ByteArrayInputStream(read(variable, file)))) {
                certificates.add((X509Certificate) certificate);
            }
        } catch (CertificateException e) {
            throw new IllegalArgumentException(variable + ": " + file + " holds no usable PEM certificate", e);
        }
        if (certificates.isEmpty()) {
            throw new IllegalArgumentException(variable + ": " + file + " holds no PEM certificate");
        }
        return certificates;
    }

    private static PrivateKey privateKey(String variable, String file, PublicKey certified) {
        String pem = new String(read(variable, file), StandardCharsets.ISO_8859_1);
        int begin = pem.indexOf(KEY_BEGIN);
        int end = pem.indexOf(KEY_END, Math.max(begin, 0));
        if (begin < 0 || end < 0) {
            throw new IllegalArgumentException(variable + ": " + file
                    + " holds no unencrypted PKCS#8 private key (" + KEY_BEGIN + ")");
        }
        PrivateKey key;
        try {
            key = KeyFactory.getInstance(certified.getAlgorithm()).generatePrivate(new PKCS8EncodedKeySpec(
                    Base64.getMimeDecoder().decode(pem.substring(begin + KEY_BEGIN.length(), end))));
        } catch (GeneralSecurityException | IllegalArgumentException e) {
            throw new IllegalArgumentException(variable + ": " + file + " holds no usable "
                    + certified.getAlgorithm() + " private key, which the certificate needs", e);
        }
        if (!pair(key, certified)) {
            throw new IllegalArgumentException(variable + ": " + file
                    + " is not the private key of the process's certificate");
        }
        return key;
    }

    /** Whether what the key signs verifies with the certified public key. */
    private static boolean pair(PrivateKey key, PublicKey certified) {
        String algorithm = switch (certified.getAlgorithm()) {
            case "RSA" -> "SHA256withRSA";
            case "EC" -> "SHA256withECDSA";
            default -> certified.getAlgorithm();
        };
        byte[] message = KEY_BEGIN.getBytes(StandardCharsets.US_ASCII);
        try {
            Signature signature = Signature.getInstance(algorithm);
            signature.initSign(key);
            signature.update(message);
            byte[] signed = signature.sign();
            signature.initVerify(certified);
            signature.update(message);
            return signature.verify(signed);
        } catch (GeneralSecurityException e) {
            return false;
        }
    }

    private static byte[] read(String variable, String file) {
        if (file.contains("-----BEGIN")) {
            throw new IllegalArgumentException(variable + " must name a PEM file, not hold its content");
        }
        try {
            return Files.readAllBytes(Path.of(file));
        } catch (IOException | InvalidPathException e) {
            throw new IllegalArgumentException(variable + ": " + file + " cannot be read: " + e, e);
        }
    }
}
