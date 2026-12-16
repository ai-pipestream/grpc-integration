package ai.pipestream.integration.sinks;

import ai.pipestream.integration.v1.Entity;
import ai.pipestream.okf.CatalogEntry;
import ai.pipestream.okf.OkfConcept;
import ai.pipestream.okf.OkfEntityMapper;
import java.util.Optional;

/** A mapper registered only through a plugin jar the tests write. */
public final class PluginMapper implements OkfEntityMapper {

    /** Creates the mapper (ServiceLoader). */
    public PluginMapper() {
    }

    @Override
    public String connectorId() {
        return "plugin";
    }

    @Override
    public Optional<CatalogEntry> entry(Entity entity) {
        return Optional.of(CatalogEntry.notFetched("items/" + entity.getRef().getNativeId() + ".md",
                OkfConcept.of("item").title(entity.getRef().getNativeId()).build(), "urn:plugin:item",
                "text/plain", "item"));
    }

    @Override
    public String title() {
        return "Plugin";
    }

    @Override
    public String description() {
        return "Plugin entities.";
    }

    @Override
    public String actor() {
        return "process:plugin";
    }

    @Override
    public String software() {
        return "plugin";
    }
}
