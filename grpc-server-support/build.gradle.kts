plugins {
    `java-library`
    `java-test-fixtures`
}

description = "The gRPC pieces every process shares: its servers and channels, and the server side of a connector"

dependencies {
    api(project(":grpc-integration-api"))
    api(libs.grpc.stub)
    api(libs.opennlp.api)
    // The transport GrpcTransport's servers and channels run on.
    runtimeOnly(libs.grpc.netty.shaded)

    testImplementation(libs.grpc.inprocess)
    testImplementation(libs.grpc.services)
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj)
    testRuntimeOnly(libs.junit.launcher)
}
