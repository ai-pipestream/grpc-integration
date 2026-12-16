package ai.pipestream.integration.sinks;

import com.google.protobuf.Any;
import java.util.HashMap;
import java.util.Map;

/**
 * What a sink holds open per binding (a store, a producer), opened again
 * when the binding's settings or secrets change.
 *
 * @param <T> what is held
 */
final class BindingCache<T extends AutoCloseable> {

    /**
     * Opens what a binding needs.
     *
     * @param <T> what is opened
     */
    @FunctionalInterface
    interface Opener<T> {
        /**
         * Opens for the settings and secrets.
         *
         * @param settings the binding's settings
         * @param secrets the binding's secrets, possibly the default instance
         * @return what was opened
         * @throws SinkFailure when they cannot be used
         */
        T open(Any settings, Any secrets) throws SinkFailure;
    }

    private record Entry<T>(Any settings, Any secrets, T value) {
    }

    private final Opener<T> opener;
    private final Map<String, Entry<T>> entries = new HashMap<>();

    /**
     * Creates a cache.
     *
     * @param opener opens what a binding needs
     */
    BindingCache(Opener<T> opener) {
        this.opener = opener;
    }

    /**
     * What the binding holds, opened for these settings and secrets.
     *
     * @param bindingId the binding
     * @param settings its settings
     * @param secrets its secrets
     * @return what it holds
     * @throws SinkFailure when they cannot be used
     */
    synchronized T get(String bindingId, Any settings, Any secrets) throws SinkFailure {
        Entry<T> entry = entries.get(bindingId);
        if (entry != null && entry.settings().equals(settings) && entry.secrets().equals(secrets)) {
            return entry.value();
        }
        T opened = opener.open(settings, secrets);
        entries.put(bindingId, new Entry<>(settings, secrets, opened));
        if (entry != null) {
            close(entry.value());
        }
        return opened;
    }

    /** Closes everything held. */
    synchronized void close() {
        entries.values().forEach(entry -> close(entry.value()));
        entries.clear();
    }

    private static void close(AutoCloseable value) {
        try {
            value.close();
        } catch (Exception e) {
            System.getLogger(BindingCache.class.getName()).log(System.Logger.Level.WARNING,
                    "closing a binding's resource failed: {0}", e.toString());
        }
    }
}
