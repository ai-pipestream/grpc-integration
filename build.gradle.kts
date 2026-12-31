import org.gradle.external.javadoc.StandardJavadocDocletOptions

// JDK 24+ warns when a library touches sun.misc.Unsafe (protobuf-java's
// UnsafeUtil) or loads native code (grpc-netty-shaded). Both are deliberate
// in those libraries, so the services and tests grant them explicitly.
val runtimeJvmArgs = listOf(
    "--enable-native-access=ALL-UNNAMED",
    "--sun-misc-unsafe-memory-access=allow",
)

// Snapshots publish to the ai.pipestream Forgejo registry (same convention
// as protomolt). Reading it needs no credentials; publishing needs
// FORGEJO_TOKEN (and optionally FORGEJO_ACTOR).
val registryUrl = "https://git.rokkon.com/api/packages/ai-pipestream/maven"
val repoUrl = "https://github.com/ai-pipestream/grpc-integration"

// Published to consumers (api on the library modules).
val publishedAlignment = listOf(
    libs.grpc.bom,
    libs.protobuf.bom,
    libs.mcp.bom,
    libs.reactor.bom,
)

// Jackson stays out of the api set: no core module exposes jackson-databind
// in its API (mcp-core brings only jackson-annotations), and an api Jackson
// platform would move a consumer's own Jackson, and its deprecations, on
// its compile classpath. On implementation it is still published in the
// runtime variant, so consumers' runtime classpath gets it.
val coreAlignment = publishedAlignment + libs.jackson.bom

subprojects {
    group = "ai.pipestream.integration"
    version = "0.1.0-SNAPSHOT"

    // Snapshots (protomolt's from Central) are checked again on every build, so a
    // new snapshot is used at once; a restored Gradle cache keeps the old one for 24 h.
    configurations.configureEach {
        resolutionStrategy.cacheChangingModulesFor(0, "seconds")
    }

    plugins.withType<JavaPlugin> {
        apply(plugin = "maven-publish")

        // grpc-java pulls an older Guava whose AbstractFuture calls the
        // terminally deprecated sun.misc.Unsafe on JDK 25; newer Guava uses
        // VarHandle instead.
        dependencies {
            constraints {
                add("implementation", "com.google.guava:guava:33.8.0-jre")
            }
            // grpc-java, protobuf-java, Jackson and the MCP SDK need every
            // module of each family on one release, and mcp-core 2.2.0
            // declares a release candidate of reactor-core that the reactor
            // platform replaces with the GA release. The platforms align this
            // build. The library modules also declare all but Jackson as api,
            // so a consumer's own modules of these families, such as
            // grpc-inprocess in its tests, resolve to the same release as
            // this core on its compile and runtime classpaths.
            coreAlignment.forEach { add("implementation", platform(it)) }
        }
        plugins.withType<JavaLibraryPlugin> {
            dependencies {
                publishedAlignment.forEach { add("api", platform(it)) }
            }
        }
        extensions.configure<JavaPluginExtension> {
            toolchain {
                languageVersion = JavaLanguageVersion.of(25)
            }
            withJavadocJar()
            withSourcesJar()
        }
        tasks.withType<Test>().configureEach {
            useJUnitPlatform()
            jvmArgs(runtimeJvmArgs)
            testLogging {
                events("failed", "skipped")
                showStackTraces = true
            }
        }
        tasks.withType<Javadoc>().configureEach {
            // Generated protobuf contracts are not our comments.
            exclude("**/ai/pipestream/integration/v1/**")
            exclude("**/ai/pipestream/integration/sinks/v1/**")
            exclude("**/ai/pipestream/okf/v1/**")
            options.encoding = "UTF-8"
            (options as StandardJavadocDocletOptions).apply {
                addBooleanOption("Xdoclint:all", true)
                addBooleanOption("Xwerror", true)
                memberLevel = JavadocMemberLevel.PROTECTED
            }
        }
        // Every compiler warning fails the build: deprecation, unchecked,
        // rawtypes and the rest of -Xlint:all.
        tasks.withType<JavaCompile>().configureEach {
            options.encoding = "UTF-8"
            options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror"))
        }
        plugins.withType<ApplicationPlugin> {
            extensions.configure<JavaApplication> {
                applicationDefaultJvmArgs = runtimeJvmArgs
            }
        }
        tasks.named("check") {
            dependsOn("javadoc")
        }

        extensions.configure<PublishingExtension> {
            repositories {
                val forgejoToken = System.getenv("FORGEJO_TOKEN")
                if (version.toString().endsWith("-SNAPSHOT") && !forgejoToken.isNullOrBlank()) {
                    maven {
                        name = "Registry"
                        url = uri(registryUrl)
                        credentials {
                            username = System.getenv("FORGEJO_ACTOR") ?: "ci"
                            password = forgejoToken
                        }
                    }
                }
            }
            publications {
                create<MavenPublication>("maven") {
                    from(components["java"])
                    pom {
                        name = project.name
                        description = providers.provider { project.description ?: project.name }
                        url = repoUrl
                        licenses {
                            license {
                                name = "Apache License, Version 2.0"
                                url = "https://www.apache.org/licenses/LICENSE-2.0"
                            }
                        }
                        scm {
                            connection = "scm:git:$repoUrl.git"
                            url = repoUrl
                        }
                    }
                }
            }
        }
    }
}
