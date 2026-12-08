plugins {
    `java-library`
}

dependencies {
    api(project(":grpc-integration-api"))
    implementation(libs.protobuf.java.util)
    implementation(libs.sqlite.jdbc)

    testImplementation(project(":grpc-integration-ledger"))
    testImplementation(libs.grpc.inprocess)
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj)
    testRuntimeOnly(libs.junit.launcher)
}
