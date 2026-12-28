import org.gradle.kotlin.dsl.testRuntimeOnly

plugins {
    id("java-library")
}

java {
    sourceCompatibility = JavaVersion.VERSION_21
    targetCompatibility = JavaVersion.VERSION_21
}

// Keep JMH and its annotation processor out of the library and unit tests.
val jmh = sourceSets.create("jmh") {
    compileClasspath += sourceSets.main.get().output
    runtimeClasspath += sourceSets.main.get().output
}

dependencies {
    testImplementation(platform("org.junit:junit-bom:6.1.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation("com.github.ben-manes.caffeine:caffeine:3.3.1")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    add(jmh.implementationConfigurationName, "org.openjdk.jmh:jmh-core:1.37")
    add(jmh.annotationProcessorConfigurationName, "org.openjdk.jmh:jmh-generator-annprocess:1.37")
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
            "Automatic-Module-Name" to "io.clorine"
        )
    }
    isPreserveFileTimestamps = false
    isReproducibleFileOrder = true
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
    description = "Short forked smoke run of every JMH workload; not a performance baseline."
    dependsOn(jmhJar)
    classpath = files(jmhJar.flatMap { it.archiveFile })
    mainClass.set("org.openjdk.jmh.Main")
    args("io.clorine.benchmark.*", "-wi", "0", "-i", "1", "-r", "100ms",
        "-f", "1", "-t", "2", "-p", "payloadBytes=256", "-foe", "true")
}
