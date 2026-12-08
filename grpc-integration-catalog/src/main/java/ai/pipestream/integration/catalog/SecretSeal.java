package ai.pipestream.integration.catalog;

/** Turns secrets into what the catalog stores, and back. */
public interface SecretSeal {

    /**
     * Seals a secret for storage.
     *
     * @param secret the secret bytes
     * @return what is stored
     */
    byte[] seal(byte[] secret);

    /**
     * Opens a stored secret.
     *
     * @param sealed what {@link #seal} returned
     * @return the secret bytes
     */
    byte[] open(byte[] sealed);
}
