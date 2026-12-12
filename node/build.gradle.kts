// A frontier node: a Spring Boot app that ingests discovered URLs into the partition stores.
plugins {
    application
    alias(libs.plugins.spring.boot)
}

application {
    mainClass = "dev.crawler.node.NodeApplication"
}

dependencies {
    implementation(platform(libs.spring.boot.bom))
    implementation(project(":url-core"))
    implementation(project(":frontier"))
    implementation(libs.spring.kafka.starter)

    testImplementation(platform(libs.spring.boot.bom))
    testImplementation(libs.spring.kafka.test.starter)
}
