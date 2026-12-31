import com.google.protobuf.gradle.id

plugins {
    application
    alias(libs.plugins.protobuf)
}

description = "The filesystem, S3, Kafka and OKF SinkServices: one sink per process"

dependencies {
    implementation(project(":grpc-integration-api"))
    implementation(project(":grpc-integration-catalog"))
    implementation(project(":grpc-output-spi"))
    implementation(project(":grpc-output-filesystem"))
    implementation(project(":grpc-output-s3"))
    implementation(project(":grpc-okf"))
    implementation(libs.sqlite.jdbc)
    implementation(project(":grpc-server-support"))
    implementation(libs.awssdk.s3)
    implementation(libs.kafka.clients)
    implementation(libs.grpc.services)
    compileOnly(libs.tomcat.annotations)
    runtimeOnly(libs.log4j.core)

    testImplementation(project(":grpc-integration-host"))
    testImplementation(testFixtures(project(":grpc-okf")))
    testImplementation(testFixtures(project(":grpc-server-support")))
    testImplementation(libs.grpc.inprocess)
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj)
    testRuntimeOnly(libs.junit.launcher)
}

protobuf {
    protoc {
        artifact = "com.google.protobuf:protoc:${libs.versions.protobuf.get()}"
    }
    plugins {
        id("grpc") {
            artifact = "io.grpc:protoc-gen-grpc-java:${libs.versions.grpc.get()}"
        }
    }
}

application {
    mainClass = "ai.pipestream.integration.sinks.SinkServer"
}

tasks.register<Test>("storesTest") {
    description = "Runs the S3, Kafka and OKF sinks against the S3 store and the Kafka broker of compose/stores.yml, which scripts/stores-test.sh starts"
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    filter {
        includeTestsMatching("*IT")
    }
    systemProperty("stores.test", "true")
    // The stores are not an input Gradle sees.
    outputs.upToDateWhen { false }
}
