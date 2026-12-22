plugins {
    application
}

description = "The core process: CatalogService, EntityService and LedgerService on one port"

dependencies {
    implementation(project(":grpc-integration-catalog"))
    implementation(project(":grpc-integration-entity"))
    implementation(project(":grpc-integration-ledger"))
    implementation(project(":grpc-server-support"))
    implementation(libs.grpc.services)
    implementation(libs.grpc.inprocess)
    runtimeOnly(libs.log4j.core)
    runtimeOnly(libs.slf4j.jdk14)

    testImplementation(libs.protomolt.projection)
    testImplementation(testFixtures(project(":grpc-server-support")))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj)
    testRuntimeOnly(libs.junit.launcher)
}

application {
    mainClass = "ai.pipestream.integration.host.IntegrationServer"
}
