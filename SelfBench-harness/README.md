# Clorine Benchmark Harness

Clorine's benchmark harness uses JMH to measure the cache workloads.

## Requirements

- JDK 21 or newer
- Linux/macOS: Bash 4+ and Python 3
- Windows: Windows PowerShell 5.1+

## Setup

**Before running the harness, copy the complete `src/` directory into this project's root directory**, alongside `build.gradle.kts`, `settings.gradle.kts`, and the benchmark scripts.

The required layout is:

```text
benchmark-harness/
├── src/
│   ├── main/java/
│   └── jmh/java/
├── build.gradle.kts
├── settings.gradle.kts
├── benchmark.sh
├── benchmark.ps1
├── benchmark.bat
├── gradlew
└── gradlew.bat
```

Keep `src/` directly in the root. The harness expects the JMH sources under `src/jmh/java`.

## Run

**Linux / macOS**

```bash
chmod +x ./gradlew ./benchmark.sh
./benchmark.sh
```

**Windows**

```bat
benchmark.bat
```

The runner lets you select the thread count and measurement mode. You can also pass options directly, for example:

```bash
./benchmark.sh -Threads 8 -Mode thrpt -NoPause
```

Benchmark logs and result files are written under `build/benchmark-results/`.

## Gradle tasks

Build the standalone JMH JAR:

```bash
./gradlew jmhJar
```

Run the short smoke check (verification only; not a performance baseline):

```bash
./gradlew jmhSmoke
```

Run JMH directly:

```bash
./gradlew benchmark --args='ClorineBenchmark -wi 3 -i 5 -w 1s -r 1s -f 2 -t 1'
```
