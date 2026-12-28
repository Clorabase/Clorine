import org.gradle.api.publish.maven.MavenPublication
import org.gradle.api.tasks.compile.JavaCompile

plugins {
    `java-library`
    `maven-publish`
}

group = "com.clorabase.clorine"
version = "1.0.0"
description = "Pure Java two-level caching library."

repositories {
    mavenCentral()
}

dependencies {
    testImplementation("org.junit.jupiter:junit-jupiter:5.10.2")
    // Benchmark-only comparison; kept out of the published runtime artifact.
    testImplementation("com.github.ben-manes.caffeine:caffeine:3.3.1")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher:1.10.2")
}

java {
    sourceCompatibility = JavaVersion.VERSION_21
    targetCompatibility = JavaVersion.VERSION_21
    withSourcesJar()
    withJavadocJar()
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    // The library uses records and other Java 21 language/API features.
    options.release.set(21)
}

tasks.test {
    useJUnitPlatform()
    testLogging {
        events("passed", "skipped", "failed")
    }
}

tasks.jar {
    manifest {
        attributes(
            "Implementation-Title" to "Clorine",
            "Implementation-Version" to project.version,
            "Automatic-Module-Name" to "com.clorabase.clorine"
        )
    }
    isPreserveFileTimestamps = false
    isReproducibleFileOrder = true
}

publishing {
    publications {
        create<MavenPublication>("mavenJava") {
            from(components["java"])
            pom {
                name.set("Clorine")
                description.set("Pure Java two-level caching library.")
            }
        }
    }
}


// Keep JMH and its annotation processor out of the library and unit tests.
val jmh = sourceSets.create("jmh") {
    compileClasspath += sourceSets.main.get().output
    runtimeClasspath += sourceSets.main.get().output
}

dependencies {
    add(jmh.implementationConfigurationName, "org.openjdk.jmh:jmh-core:1.37")
    add(jmh.annotationProcessorConfigurationName, "org.openjdk.jmh:jmh-generator-annprocess:1.37")
}

val jmhJar = tasks.register<Jar>("jmhJar") {
    group = "benchmark"
    description = "Builds the standalone JMH executable, including generated harnesses."
    archiveFileName.set("clorine-benchmarks.jar")
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE
    manifest { attributes("Main-Class" to "org.openjdk.jmh.Main") }
    from(sourceSets.main.get().output, jmh.output)
    from({ jmh.runtimeClasspath.filter { it.isFile }.map { zipTree(it) } })
    exclude("META-INF/*.SF", "META-INF/*.RSA", "META-INF/*.DSA")
    isPreserveFileTimestamps = false
    isReproducibleFileOrder = true
}

// JavaExec preserves support for: ./gradlew benchmark --args="...JMH options..."
tasks.register<JavaExec>("benchmark") {
    group = "benchmark"
    description = "Runs JMH (pass standard JMH options using --args)."
    dependsOn(jmhJar)
    classpath = files(jmhJar.flatMap { it.archiveFile })
    mainClass.set("org.openjdk.jmh.Main")
}

tasks.register<JavaExec>("jmhSmoke") {
    group = "verification"
    description = "Short forked smoke run of the four synchronous cache workloads; not a performance baseline."
    dependsOn(jmhJar)
    classpath = files(jmhJar.flatMap { it.archiveFile })
    mainClass.set("org.openjdk.jmh.Main")
    args("com\\.clorabase\\.clorine\\.benchmark\\.ClorineBenchmark\\.(memoryRead|diskRead|mix|diskWrite)",
        "-wi", "0", "-i", "1", "-r", "100ms", "-f", "1", "-t", "2",
        "-p", "payloadBytes=256", "-foe", "true")
}
