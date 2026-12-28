#!/usr/bin/env bash
# Runs Clorine, Caffeine and Ehcache with Clorine's exact JMH configuration at
# one or more thread counts. A Clorine/ module folder here is used directly;
# otherwise Clorine is resolved from JitPack like the other dependencies.
#   ./run-benchmarks.sh 1 8      # single-threaded and 8-thread runs
#   REBUILD=1 ./run-benchmarks.sh 1
#   OFFLINE=1 ./run-benchmarks.sh 1
#   PRESET=small ./run-benchmarks.sh 1   # small cache-size preset
set -euo pipefail
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
cd "$SCRIPT_DIR"
if [[ -z "${JAVA_HOME:-}" && -x "$SCRIPT_DIR/jdk/bin/java" ]]; then
    export JAVA_HOME="$SCRIPT_DIR/jdk"
fi
if [[ -n "${JAVA_HOME:-}" ]]; then
    export PATH="$JAVA_HOME/bin:$PATH"
fi
command -v java >/dev/null 2>&1 || {
    echo "JDK 21+ is required. Set JAVA_HOME or put java on PATH." >&2
    exit 1
}

THREAD_COUNTS=("$@")
if ((${#THREAD_COUNTS[@]} == 0)); then THREAD_COUNTS=(1 8); fi
PRESET="${PRESET:-medium}"
case "$PRESET" in
    small|medium|large) ;;
    *) echo "PRESET must be small, medium, or large (got '$PRESET')." >&2; exit 1;;
esac
CLORINE_VERSION="${CLORINE_VERSION:-fa7b8a7f3d}"
CLORINE_SOURCE="jitpack"
if [[ -d "$SCRIPT_DIR/Clorine" ]]; then
    if [[ -f "$SCRIPT_DIR/Clorine/build.gradle.kts" && -d "$SCRIPT_DIR/Clorine/src/main/java" ]]; then
        CLORINE_SOURCE="local"
    else
        echo "The Clorine/ folder here is not a usable Clorine module (expected Clorine/build.gradle.kts and Clorine/src/main/java)." >&2
        echo "Complete the copy from https://github.com/Clorabase/Clorine/tree/main/Clorine, or remove/rename the folder to use JitPack." >&2
        exit 1
    fi
fi
if [[ "$CLORINE_SOURCE" == "local" ]]; then
    echo "Clorine source: local (Clorine/)"
else
    echo "Clorine source: JitPack $CLORINE_VERSION"
fi
echo "Cache preset: $PRESET"
EXPECTED_BUILD_ID="clorine-local-module-v7-barrier-isolation"
BENCH_JAR="$SCRIPT_DIR/build/libs/cache-benchmarks-${EXPECTED_BUILD_ID}.jar"
FINGERPRINT_FILE="$SCRIPT_DIR/build/cache-arena-inputs.sha256"

jar_has_expected_build_id() {
    [[ -f "$BENCH_JAR" ]] || return 1
    command -v unzip >/dev/null 2>&1 || return 0
    unzip -p "$BENCH_JAR" META-INF/MANIFEST.MF 2>/dev/null | tr -d '\r' | grep -qx "Cache-Arena-Build-Id: ${EXPECTED_BUILD_ID}"
}

sha256_file() {
    if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | awk '{print $1}'
    else shasum -a 256 "$1" | awk '{print $1}'; fi
}
compute_fingerprint() {
    local files=() file
    for file in build.gradle settings.gradle gradlew gradlew.bat \
        gradle/wrapper/gradle-wrapper.jar gradle/wrapper/gradle-wrapper.properties \
        gradle/gradle-daemon-jvm.properties; do
        [[ -f "$file" ]] && files+=("$file")
    done
    while IFS= read -r file; do files+=("$file"); done \
        < <(find src/main/java -type f 2>/dev/null | LC_ALL=C sort)
    if [[ "$CLORINE_SOURCE" == "local" ]]; then
        for file in Clorine/build.gradle.kts Clorine/settings.gradle Clorine/settings.gradle.kts; do
            [[ -f "$file" ]] && files+=("$file")
        done
        while IFS= read -r file; do files+=("$file"); done \
            < <(find Clorine/src/main/java -type f 2>/dev/null | LC_ALL=C sort)
    fi
    {
        printf 'clorineVersion=%s\n' "$CLORINE_VERSION"
        printf 'clorineSource=%s\n' "$CLORINE_SOURCE"
        for file in "${files[@]}"; do
            printf 'file=%s\nsha256=%s\n' "$file" "$(sha256_file "$file")"
        done
    } | if command -v sha256sum >/dev/null 2>&1; then sha256sum | awk '{print $1}'
        else shasum -a 256 | awk '{print $1}'; fi
}

fingerprint="$(compute_fingerprint)"
needs_build=0
if [[ "${REBUILD:-0}" == "1" ]] || ! jar_has_expected_build_id || [[ ! -f "$FINGERPRINT_FILE" ]]; then
    needs_build=1
elif [[ "$(tr -d '[:space:]' < "$FINGERPRINT_FILE")" != "$fingerprint" ]]; then
    needs_build=1
fi
if (( needs_build )); then
    gradle_args=(--console=plain)
    [[ "${OFFLINE:-0}" == "1" ]] && gradle_args+=(--offline)
    gradle_tasks=(jmhJar)
    [[ "${REBUILD:-0}" == "1" ]] && gradle_tasks=(clean jmhJar)
    ./gradlew "${gradle_args[@]}" -PclorineVersion="$CLORINE_VERSION" "${gradle_tasks[@]}"
    if ! jar_has_expected_build_id; then
        echo "Benchmark JAR is missing or does not match build $EXPECTED_BUILD_ID: $BENCH_JAR" >&2
        exit 1
    fi
    printf '%s\n' "$fingerprint" > "$FINGERPRINT_FILE"
else
    echo "Reusing $BENCH_JAR (build $EXPECTED_BUILD_ID)"
fi

for threads in "${THREAD_COUNTS[@]}"; do
    out="$SCRIPT_DIR/results/t${threads}-${PRESET}"
    mkdir -p "$out"
    jvm=(-Xmx1g)
    common=(-wi 3 -i 5 -w 1s -r 1s -t "$threads" -f 2 -p payloadBytes=1024 -p cachePreset="$PRESET" -bm thrpt -v NORMAL -foe true)
    echo "=== Clorine @ ${threads} thread(s) ==="
    java "${jvm[@]}" -jar "$BENCH_JAR" "${common[@]}" \
        'com\.clorabase\.clorine\.benchmark\.ClorineBenchmark\.(memoryRead|diskRead|mix|diskWrite)' \
        -rf json -rff "$out/clorine.json" > "$out/clorine.log" 2>&1
    grep -E '^ClorineBenchmark\.' "$out/clorine.log" | tail -4
    echo "=== Caffeine @ ${threads} thread(s) ==="
    java "${jvm[@]}" -jar "$BENCH_JAR" "${common[@]}" \
        'com\.clorabase\.clorine\.benchmark\.CaffeineBenchmark' \
        -rf json -rff "$out/caffeine.json" > "$out/caffeine.log" 2>&1
    grep -E '^CaffeineBenchmark\.' "$out/caffeine.log" | tail -1
    echo "=== Ehcache @ ${threads} thread(s) ==="
    java "${jvm[@]}" -jar "$BENCH_JAR" "${common[@]}" \
        'com\.clorabase\.clorine\.benchmark\.EhcacheBenchmark' \
        -rf json -rff "$out/ehcache.json" > "$out/ehcache.log" 2>&1
    grep -E '^EhcacheBenchmark\.' "$out/ehcache.log" | tail -4
done
echo "Results written under $SCRIPT_DIR/results/t<threads>-<preset>/"
