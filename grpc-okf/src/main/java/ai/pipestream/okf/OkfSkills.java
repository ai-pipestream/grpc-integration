package ai.pipestream.okf;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;

/**
 * Attested Computation contract files recorded in every bundle (§10). The
 * producer writes the contract; it does not execute it.
 */
public final class OkfSkills {

    /** Bundle path of the Attested Computation concept. */
    public static final String COMPUTATION_PATH = "attested-computations/run-okf-sink.md";
    /** Executor skill path. */
    public static final String EXECUTOR_PATH = "references/skills/run-okf-sink.md";
    /** Attester path. */
    public static final String ATTESTER_PATH = "references/attesters/okf-conformance.md";
    /** Title of the Attested Computation concept. */
    public static final String COMPUTATION_TITLE = "Run the OKF sink";

    private OkfSkills() {
    }

    /**
     * The Attested Computation concept for the OKF sink rendering one
     * connection.
     *
     * @param generatedBy actor
     * @param at generation instant
     * @return the concept
     */
    public static OkfConcept computation(String generatedBy, Instant at) {
        return OkfConcept.of("Attested Computation")
                .title(COMPUTATION_TITLE)
                .description("Contract for the OKF sink run that produced this bundle.")
                .runtime("grpc")
                .parameter(new OkfConcept.Parameter("connector_id", "string", true))
                .parameter(new OkfConcept.Parameter("connection_id", "string", true))
                .executor(new OkfConcept.Executor("/" + EXECUTOR_PATH,
                        List.of("okf/index.md", "bundle.zip", "bundle.warc.gz")))
                .attester(new OkfConcept.Attester("/" + ATTESTER_PATH))
                .generated(new OkfConcept.Generated(generatedBy, at))
                .body("This document records the attested-computation contract. "
                        + "The producer does not execute the runtime.")
                .build();
    }

    /**
     * Executor skill markdown (itself a concept so §11 applies).
     *
     * @param generatedBy actor
     * @param at generation instant
     * @return the concept
     */
    public static OkfConcept executorSkill(String generatedBy, Instant at) {
        return OkfConcept.of("Skill")
                .title("run-okf-sink")
                .description("How the OKF sink renders a connection's entities.")
                .generated(new OkfConcept.Generated(generatedBy, at))
                .body("""
                        Bind the OKF sink (`sink_id` `okf`) to the connection with
                        `CatalogService.PutSinkBinding`. The core delivers the
                        connection's recorded changes over `SinkService.Deliver`.

                        The sink maps each entity through the connector's CEL rule
                        file (`<connector>.okf.txtpb`), keeps the latest entry per
                        entity, and rewrites the bundle once deliveries go quiet:

                        * `okf/index.md` and the concept tree
                        * `bundle.zip` — the tree as one archive
                        * `bundle.warc.gz` — captured source bytes and conversions
                        """)
                .build();
    }

    /**
     * Attester concept: OKF §11 conformance.
     *
     * @param generatedBy actor
     * @param at generation instant
     * @return the concept
     */
    public static OkfConcept attester(String generatedBy, Instant at) {
        return OkfConcept.of("Attester")
                .title("okf-conformance")
                .description("Deterministic OKF v0.2 frontmatter checks.")
                .generated(new OkfConcept.Generated(generatedBy, at))
                .body("Reject the bundle when any non-reserved markdown file lacks a "
                        + "parseable YAML frontmatter `type`, or when reserved "
                        + "`index.md` / `log.md` violate §8 / §9.")
                .build();
    }

    /**
     * UTF-8 bytes of a skill/attester file (used when putting via {@link OkfBundle#putConcept}).
     *
     * @param concept concept
     * @return rendered markdown
     */
    public static byte[] render(OkfConcept concept) {
        return OkfYaml.render(concept).getBytes(StandardCharsets.UTF_8);
    }
}
