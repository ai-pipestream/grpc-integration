plugins {
    `java-library`
}

description = "Server-side gRPC pieces every connector process shares"

dependencies {
    api(project(":grpc-integration-api"))
    api(libs.grpc.stub)
    api(libs.opennlp.api)

    testImplementation(libs.grpc.inprocess)
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj)
    testRuntimeOnly(libs.junit.launcher)
}
