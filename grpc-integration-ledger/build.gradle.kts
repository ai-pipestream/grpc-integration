plugins {
    `java-library`
}

dependencies {
    api(project(":grpc-integration-api"))

    testImplementation(libs.grpc.inprocess)
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj)
    testRuntimeOnly(libs.junit.launcher)
}
