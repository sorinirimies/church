// The Kotlin half of the interop check: a command line over the published arrow-resilience-kit and Lettuce, driven by scripts/interop_kotlin.nu.
// It is not part of the Rust build and is never run in CI.
plugins {
    kotlin("jvm") version "2.5.0"
    application
}

repositories { mavenCentral() }

dependencies {
    implementation("io.github.sorinirimies.arrow:arrow-resilience-kit-jvm:0.11.7")
    implementation("io.lettuce:lettuce-core:7.9.0.RELEASE")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
    runtimeOnly("org.slf4j:slf4j-nop:2.0.17")
}

application { mainClass.set("church.interop.MainKt") }
