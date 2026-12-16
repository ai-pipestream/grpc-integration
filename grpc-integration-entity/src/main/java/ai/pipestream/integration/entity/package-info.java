/**
 * The connector platform's per-entity facade, served as
 * {@code ai.pipestream.integration.v1.EntityService}: it resolves saved
 * connections from the catalog, runs the hooks registered around an action
 * and calls the connector, so callers never hold secrets.
 */
package ai.pipestream.integration.entity;
