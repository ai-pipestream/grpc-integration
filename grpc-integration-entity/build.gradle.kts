plugins {
    `java-library`
}

description = "The contract's EntityService: the per-entity facade over the catalog, the hooks and the connectors"

dependencies {
    api(project(":grpc-integration-api"))
    api(project(":grpc-integration-catalog"))
    implementation(project(":grpc-server-support"))
    implementation(libs.protomolt.mapper.cel)
    implementation(libs.protomolt.projection)
    implementation(libs.sqlite.jdbc)

    testImplementation(project(":grpc-integration-ledger"))
    testImplementation(libs.grpc.inprocess)
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj)
    testRuntimeOnly(libs.junit.launcher)
}
