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
        mavenCentral()
    }
}
