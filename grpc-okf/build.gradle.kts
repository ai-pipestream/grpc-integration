plugins {
    `java-library`
    `java-test-fixtures`
    alias(libs.plugins.protobuf)
}

dependencies {
    implementation(project(":grpc-output-spi"))
    implementation(libs.jackson.databind)
    implementation(libs.jackson.dataformat.yaml)
    implementation(libs.protomolt.mapper.cel)
    api(libs.protobuf.java)
    api(project(":grpc-integration-api"))

    testImplementation(project(":grpc-output-filesystem"))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj)
    testRuntimeOnly(libs.junit.launcher)
}

protobuf {
    protoc {
        artifact = "com.google.protobuf:protoc:${libs.versions.protobuf.get()}"
    }
}
