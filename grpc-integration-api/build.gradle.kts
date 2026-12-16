import com.google.protobuf.gradle.id

plugins {
    `java-library`
    alias(libs.plugins.protobuf)
}

dependencies {
    // grpc-protobuf brings proto-google-common-protos, which holds
    // google/rpc/status.proto and its generated classes.
    api(libs.grpc.protobuf)
    api(libs.grpc.stub)
    api(libs.protobuf.java)
    compileOnly(libs.tomcat.annotations)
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
    generateProtoTasks {
        all().forEach { task ->
            task.plugins {
                id("grpc")
            }
            task.generateDescriptorSet = true
            task.descriptorSetOptions.includeSourceInfo = true
            task.descriptorSetOptions.includeImports = true
            task.descriptorSetOptions.path =
                layout.buildDirectory.file("descriptors/${task.sourceSet.name}/integration.desc").get().asFile.path
        }
    }
}

// The contract's descriptor set, comments included, for callers that describe the rpcs (the MCP tools).
tasks.processResources {
    dependsOn("generateProto")
    from(layout.buildDirectory.dir("descriptors/main")) {
        into("ai/pipestream/integration/v1")
    }
}
