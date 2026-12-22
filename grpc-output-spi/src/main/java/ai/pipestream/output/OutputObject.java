package ai.pipestream.output;

import java.util.Objects;

/**
 * One object to persist: its key, its bytes and their media type.
 *
 * @param key store-relative path ({@link ObjectKeys#require})
 * @param content the bytes
 * @param mediaType MIME type
 */
public record OutputObject(String key, OutputContent content, String mediaType) {

    /**
     * Checks the key.
     *
     * @param key store-relative path
     * @param content the bytes
     * @param mediaType MIME type
     * @throws IllegalArgumentException when the key is not a relative path
     */
    public OutputObject {
        ObjectKeys.require(key);
        Objects.requireNonNull(content, "content");
        Objects.requireNonNull(mediaType, "mediaType");
    }

    /**
     * Creates an object of bytes held in memory.
     *
     * @param key store-relative path
     * @param bytes the bytes, copied
     * @param mediaType MIME type
     * @return the object
     * @throws IllegalArgumentException when the key is not a relative path
     */
    public static OutputObject of(String key, byte[] bytes, String mediaType) {
        return new OutputObject(key, OutputContent.of(bytes), mediaType);
    }
}
