plugins {
    `java-library`
}

description = "Server-side gRPC pieces every connector process shares"

dependencies {
    api(libs.grpc.stub)

    testImplementation(libs.grpc.inprocess)
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj)
    testRuntimeOnly(libs.junit.launcher)
}
