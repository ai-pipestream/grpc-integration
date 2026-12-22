package ai.pipestream.server;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.UUID;

/**
 * A certificate authority made for one test with the JDK's {@code keytool}.
 * It issues certificates for {@code localhost} and {@code 127.0.0.1}, usable
 * by servers and clients, and writes everything as PEM files.
 */
public final class TestAuthority {

    private static final String CA = "authority";

    private final Path directory;
    private final Path store;
    private final String password = UUID.randomUUID().toString();
    private final Path certificate;

    private TestAuthority(Path directory) throws IOException, GeneralSecurityException {
        this.directory = directory;
        this.store = directory.resolve("authority.p12");
        keytool("-genkeypair", "-alias", CA, "-dname", "CN=test authority " + directory.getFileName(), "-ext", "bc:c");
        this.certificate = pem(CA + ".pem", "CERTIFICATE", List.of(keys().getCertificate(CA).getEncoded()));
    }

    /**
     * The PEM files of an issued certificate.
     *
     * @param certificate the certificate, then the authority's
     * @param key the private key, unencrypted PKCS#8
     */
    public record Identity(Path certificate, Path key) {
    }

    /**
     * Makes an authority.
     *
     * @param directory an existing directory of its own
     * @return the authority
     * @throws IOException when a file cannot be written or keytool fails
     * @throws GeneralSecurityException when what keytool made cannot be read
     */
    public static TestAuthority in(Path directory) throws IOException, GeneralSecurityException {
        return new TestAuthority(directory);
    }

    /**
     * The authority's own certificate, for a trust file.
     *
     * @return the PEM file
     */
    public Path certificate() {
        return certificate;
    }

    /**
     * Issues a certificate.
     *
     * @param name names the files and the subject
     * @return the certificate and its key
     * @throws IOException when a file cannot be written or keytool fails
     * @throws GeneralSecurityException when what keytool made cannot be read
     */
    public Identity issue(String name) throws IOException, GeneralSecurityException {
        keytool("-genkeypair", "-alias", name, "-dname", "CN=" + name, "-signer", CA,
                "-ext", "san=dns:localhost,ip:127.0.0.1");
        KeyStore keys = keys();
        List<byte[]> chain = new ArrayList<>();
        for (Certificate one : keys.getCertificateChain(name)) {
            chain.add(one.getEncoded());
        }
        return new Identity(pem(name + ".pem", "CERTIFICATE", chain), pem(name + ".key", "PRIVATE KEY",
                List.of(keys.getKey(name, password.toCharArray()).getEncoded())));
    }

    private KeyStore keys() throws IOException, GeneralSecurityException {
        return KeyStore.getInstance(store.toFile(), password.toCharArray());
    }

    private Path pem(String file, String type, List<byte[]> blocks) throws IOException {
        StringBuilder pem = new StringBuilder();
        for (byte[] block : blocks) {
            pem.append("-----BEGIN ").append(type).append("-----\n")
                    .append(Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(block))
                    .append("\n-----END ").append(type).append("-----\n");
        }
        return Files.writeString(directory.resolve(file), pem);
    }

    private void keytool(String... arguments) throws IOException {
        List<String> command = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "keytool").toString()));
        command.addAll(List.of(arguments));
        command.addAll(List.of("-keyalg", "EC", "-groupname", "secp256r1", "-validity", "2", "-storetype", "PKCS12",
                "-keystore", store.toString(), "-storepass", password));
        Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        try {
            if (process.waitFor() != 0) {
                throw new IOException("keytool failed: " + output);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted while keytool ran", e);
        }
    }
}
