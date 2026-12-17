plugins {
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}

rootProject.name = "grpc-integration"

include("grpc-sync-api")
include("grpc-integration-api")
include("grpc-integration-ledger")
include("grpc-integration-catalog")
include("grpc-integration-entity")
include("grpc-integration-host")
include("grpc-integration-sinks")
include("grpc-sync-service")
include("grpc-okf")
include("grpc-output-spi")
include("grpc-output-filesystem")
include("grpc-output-s3")
include("grpc-mcp")
include("grpc-connect")
include("grpc-server-support")

dependencyResolutionManagement {
    repositories {
        // protomolt (group ai.pipestream): a `publishToMavenLocal` from a
        // protomolt checkout wins, else Maven Central's snapshot repository.
        mavenLocal {
            content {
                includeGroup("ai.pipestream")
            }
        }
        mavenCentral()
        maven {
            name = "CentralSnapshots"
            url = uri("https://central.sonatype.com/repository/maven-snapshots/")
            mavenContent {
                snapshotsOnly()
                includeGroup("ai.pipestream")
            }
        }
    }
}
