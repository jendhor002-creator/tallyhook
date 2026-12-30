// This file builds webhook persistence and delivery without depending on the API module.
plugins {
    alias(libs.plugins.kotlin.spring)
}

dependencies {
    implementation(libs.spring.boot.starter.jdbc)
    implementation(libs.spring.boot.starter.web)
    implementation(libs.spring.boot.starter.validation)
    implementation(libs.spring.kafka)
    implementation(libs.spring.rabbit)
    implementation(libs.jackson.module.kotlin)
    implementation(libs.micrometer.registry.prometheus)
    testImplementation(libs.junit.jupiter)
}
