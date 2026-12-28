# CrossBench Harness

CrossBench runs Clorine, Caffeine, and Ehcache using a common JMH benchmark suite. It reports throughput and latency comparisons and exports the run results.

## Requirements

- JDK 21 or newer.
- Internet access for the first build, so Gradle can download the wrapper distribution and benchmark dependencies.
- Windows: PowerShell 5.1 or newer.
- Linux/macOS: Bash.

## Setup

1. Download or clone the `CrossBench-harness` directory.
2. Place the complete **`src` directory directly in the CrossBench-harness root**, next to `build.gradle`, `settings.gradle`, and the benchmark scripts.

   The expected layout is:

   ```text
   CrossBench-harness/
   ├── src/
   │   └── main/
   │       └── java/
   │           └── ...
   ├── build.gradle
   ├── settings.gradle
   ├── gradlew
   ├── gradlew.bat
   ├── benchmark.bat
   ├── benchmark.ps1
   └── run-benchmarks.sh
   ```

   Do not place `src` inside another nested project directory. The Gradle build reads benchmark sources from `src/main/java` relative to this root.

3. Ensure that `java -version` reports JDK 21 or newer. Set `JAVA_HOME` when the JDK is not already on your `PATH`.

### Clorine source selection

By default, the harness resolves the configured Clorine version from JitPack. To benchmark a local Clorine checkout instead, copy the repository's **`Clorine/` module directory** into the CrossBench-harness root:

```text
CrossBench-harness/
├── Clorine/
│   ├── build.gradle.kts
│   └── src/
├── src/
├── build.gradle
└── ...
```

The local module must contain `Clorine/build.gradle.kts` and `Clorine/src/main/java`. When present, the build automatically substitutes the local module for the JitPack dependency.

## Run

From the `CrossBench-harness` directory:

**Windows (PowerShell):**

```powershell
.\benchmark.bat
```

You can also run the script directly:

```powershell
.\benchmark.ps1 -Threads 8 -NoPause
```

**Linux/macOS:**

```bash
chmod +x gradlew run-benchmarks.sh
./run-benchmarks.sh
```

The comparison runner defaults to 1-thread and 8-thread runs when no thread counts are supplied:

```bash
./run-benchmarks.sh 1 8
```

The Gradle wrapper can also build the JMH executable directly:

```bash
./gradlew jmhJar
```

## Common options

The Windows and Linux/macOS dashboard scripts support matching benchmark settings. For example:

```powershell
.\benchmark.ps1 -Threads 8 -Preset large -NoPause
.\benchmark.ps1 -Threads 1 -Warmup 0 -Iterations 1 -MeasurementTime 100ms -Forks 1 -NoPause
```

Available presets are `small`, `medium`, and `large`. The comparison runner uses the medium preset by default. You can select a preset for the Linux/macOS runner with:

```bash
PRESET=small ./run-benchmarks.sh 1
```

Useful environment settings for `run-benchmarks.sh`:

- `PRESET=small|medium|large` selects the cache-size preset.
- `REBUILD=1` forces a clean rebuild of the benchmark JAR.
- `OFFLINE=1` asks Gradle to use only dependencies already cached locally.
- `CLORINE_VERSION=<tag-or-version>` selects the JitPack Clorine version when no local `Clorine/` module is present.

The dashboard scripts accept `-Help` for the full option list. Use `-NoPause` for automated or redirected runs.

## Results

The Windows and Linux/macOS dashboard scripts write benchmark logs, result data, and a self-contained HTML comparison report to the configured results directory (default: `results/`).

The `run-benchmarks.sh` script writes per-library JSON results and logs under:

```text
results/
├── t1-medium/
└── t8-medium/
```

Each thread-count/preset folder contains Clorine, Caffeine, and Ehcache result JSON files and logs. These runs are comparative measurements; use the same machine, JDK, cache preset, and runtime conditions when comparing changes.
