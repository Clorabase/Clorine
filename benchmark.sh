#!/usr/bin/env bash
# Clorine Benchmark Studio: Linux-native dashboard for the Gradle / JMH benchmark suite.
# Requires Bash 4+, Python 3, and a full JDK 21+. All Gradle/JMH output is kept in logs.

set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
cd "$SCRIPT_DIR"

# Defaults mirror benchmark.ps1.
JAVA_HOME_ARG="${JAVA_HOME:-}"
ENV_NO_COLOR_VALUE="${NO_COLOR:-}"
INCLUDE='com\.clorabase\.clorine\.benchmark\.ClorineBenchmark\.(memoryRead|diskRead|mix|diskWrite)'
WARMUP=3
ITERATIONS=5
WARMUP_TIME='1s'
MEASUREMENT_TIME='1s'
THREADS=1
FORKS=2
PAYLOAD_BYTES=1024
MODE='thrpt'
RESULT_FORMAT='json'
RESULTS_DIRECTORY='build/benchmark-results'
ASCII=0
GC=0
NO_PAUSE=0
NO_COLOR=0
NO_PROGRESS=0
THREADS_SET=0
MODE_SET=0

usage() {
    cat <<'USAGE'
Clorine Benchmark Studio — Linux runner

Usage:
  ./benchmark.sh [options]

Requirements: Bash 4+, Python 3, and a full JDK 21+.

Options (same configurations as benchmark.ps1):
  -JavaHome PATH          JDK root directory (defaults to JAVA_HOME / PATH)
  -Include REGEX          JMH benchmark selection regex
  -Warmup N               Warmup iterations: 0..1000 (default: 3)
  -Iterations N           Measurement iterations: 1..1000 (default: 5)
  -WarmupTime TIME        JMH warmup duration (default: 1s)
  -MeasurementTime TIME   JMH measurement duration (default: 1s)
  -Threads N              JMH worker threads: 1..256 (default: 1)
  -Forks N                JMH forks: 1..100 (default: 2)
  -PayloadBytes N         Payload size: 1..16777216 (default: 1024)
  -Mode MODE              thrpt, avgt, sample, or ss (default: thrpt)
  -ResultFormat FORMAT    json or csv (default: json)
  -ResultsDirectory PATH Report/log directory (default: build/benchmark-results)
  -Ascii                  Use ASCII borders and bars
  -Gc                     Enable JMH's GC profiler (-prof gc)
  -NoPause                Do not wait for ENTER before exit
  -NoColor                Disable ANSI colors (also honors NO_COLOR)
  -NoProgress             Disable the live status line
  -Help                   Show this help

Interactive defaults:
  When -Threads is omitted, a terminal run offers 1 or 8 worker threads.
  When -Mode is omitted, a terminal run offers Throughput or Sampled mode.
  Redirected / CI runs default to 1 thread and throughput mode.

Examples:
  ./benchmark.sh
  ./benchmark.sh -Threads 8 -Mode thrpt -NoPause
  ./benchmark.sh -Include '.*memoryRead' -Threads 4 -Mode sample -NoPause
  ./benchmark.sh -Warmup 0 -Iterations 1 -MeasurementTime 100ms -Forks 1 -Ascii -NoPause
USAGE
}

fail() {
    printf '\n%s\n' "ERROR: $*" >&2
    exit 2
}

# PowerShell-style parameter names are retained for parity. Long GNU-style aliases
# are accepted as well; both -Name value and --name=value forms work.
while (($#)); do
    arg="$1"
    shift
    [[ "$arg" == '-Help' || "$arg" == '--help' || "$arg" == '-h' || "$arg" == '-?' ]] && { usage; exit 0; }

    if [[ "$arg" != -* ]]; then
        fail "Unexpected positional argument: $arg (use -Help for usage)"
    fi

    if [[ "$arg" == *=* ]]; then
        key="${arg%%=*}"
        value="${arg#*=}"
        has_value=1
    else
        key="$arg"
        value=''
        has_value=0
    fi
    key="${key#--}"
    key="${key#-}"
    key="${key,,}"

    case "$key" in
        ascii|gc|nopause|nocolor|noprogress)
            ((has_value == 0)) || fail "-$key does not take a value"
            case "$key" in
                ascii) ASCII=1 ;;
                gc) GC=1 ;;
                nopause) NO_PAUSE=1 ;;
                nocolor) NO_COLOR=1 ;;
                noprogress) NO_PROGRESS=1 ;;
            esac
            ;;
        javahome|java-home|include|warmup|iterations|warmuptime|warmup-time|measurementtime|measurement-time|threads|forks|payloadbytes|payload-bytes|mode|resultformat|result-format|resultsdirectory|results-directory)
            if ((has_value == 0)); then
                (($#)) || fail "-$key requires a value"
                value="$1"
                shift
            fi
            case "$key" in
                javahome|java-home) JAVA_HOME_ARG="$value" ;;
                include) INCLUDE="$value" ;;
                warmup) WARMUP="$value" ;;
                iterations) ITERATIONS="$value" ;;
                warmuptime|warmup-time) WARMUP_TIME="$value" ;;
                measurementtime|measurement-time) MEASUREMENT_TIME="$value" ;;
                threads) THREADS="$value"; THREADS_SET=1 ;;
                forks) FORKS="$value" ;;
                payloadbytes|payload-bytes) PAYLOAD_BYTES="$value" ;;
                mode) MODE="${value,,}"; MODE_SET=1 ;;
                resultformat|result-format) RESULT_FORMAT="${value,,}" ;;
                resultsdirectory|results-directory) RESULTS_DIRECTORY="$value" ;;
            esac
            ;;
        *) fail "Unknown option: $arg (use -Help for usage)" ;;
    esac
done

is_uint() { [[ "$1" =~ ^[0-9]+$ ]]; }
validate_range() {
    local name="$1" value="$2" minimum="$3" maximum="$4"
    is_uint "$value" || fail "$name must be an integer"
    # Force base 10 to avoid octal interpretation of values such as 08.
    local number=$((10#$value))
    ((number >= minimum && number <= maximum)) || fail "$name must be between $minimum and $maximum"
    printf -v "$name" '%d' "$number"
}
validate_range WARMUP "$WARMUP" 0 1000
validate_range ITERATIONS "$ITERATIONS" 1 1000
validate_range THREADS "$THREADS" 1 256
validate_range FORKS "$FORKS" 1 100
validate_range PAYLOAD_BYTES "$PAYLOAD_BYTES" 1 16777216
[[ "$WARMUP_TIME" =~ ^[0-9]+(ns|us|ms|s|m|h)$ ]] || fail '-WarmupTime must look like 100ms, 1s, or 2m'
[[ "$MEASUREMENT_TIME" =~ ^[0-9]+(ns|us|ms|s|m|h)$ ]] || fail '-MeasurementTime must look like 100ms, 1s, or 2m'
case "$MODE" in thrpt|avgt|sample|ss) ;; *) fail '-Mode must be thrpt, avgt, sample, or ss' ;; esac
case "$RESULT_FORMAT" in json|csv) ;; *) fail '-ResultFormat must be json or csv' ;; esac
[[ -n "$INCLUDE" ]] || fail '-Include cannot be empty'

# Console capabilities are independent: ASCII glyphs and color can be disabled
# separately, while progress is automatically disabled for redirected output.
INTERACTIVE=0
if [[ -t 0 && -t 1 ]]; then INTERACTIVE=1; fi
USE_COLOR=1
if ((NO_COLOR)) || [[ -n "$ENV_NO_COLOR_VALUE" ]]; then USE_COLOR=0; fi
TERM_NAME="${TERM:-}"
if ((ASCII)) || [[ "${CLORINE_ASCII:-0}" == 1 || "$TERM_NAME" == dumb ]]; then
    UNICODE=0
else
    LOCALE_TEXT="${LC_ALL:-${LC_CTYPE:-${LANG:-}}}"
    if [[ "$LOCALE_TEXT" =~ [Uu][Tt][Ff]-?8 ]]; then UNICODE=1; else UNICODE=0; fi
fi
LIVE=1
if ((NO_PROGRESS)) || ((!INTERACTIVE)) || [[ "${TERM:-}" == dumb ]]; then LIVE=0; fi

if ((UNICODE)); then
    TL='╭'; TR='╮'; BL='╰'; BR='╯'; H='─'; V='│'; MD='·'
    CHECK='✔'; CROSS='✗'; NOW='›'; FULL='█'; HALF='▌'; EMPTY='░'
    SPIN=('⠋' '⠙' '⠹' '⠸' '⠼' '⠴' '⠦' '⠧'); PLUS_MINUS='±'
else
    TL='+'; TR='+'; BL='+'; BR='+'; H='-'; V='|'; MD='.'
    CHECK='v'; CROSS='x'; NOW='>'; FULL='#'; HALF='='; EMPTY='.'
    SPIN=('|' '/' '-' $'\\'); PLUS_MINUS='+/-'
fi

# ANSI roles match the PowerShell dashboard palette.
RESET=$'\033[0m'
if ((USE_COLOR)); then
    C_FRAME=$'\033[35m'; C_BRAND=$'\033[36m'; C_STRONG=$'\033[97m'; C_TEXT=$'\033[37m'
    C_MUTED=$'\033[90m'; C_OK=$'\033[32m'; C_WARN=$'\033[33m'; C_BAD=$'\033[31m'
else
    C_FRAME=''; C_BRAND=''; C_STRONG=''; C_TEXT=''; C_MUTED=''; C_OK=''; C_WARN=''; C_BAD=''; RESET=''
fi

WIDTH=74
INNER=72
LIVE_WIDTH=74
if [[ -n "${COLUMNS:-}" ]] && ((COLUMNS >= 40 && COLUMNS < LIVE_WIDTH)); then LIVE_WIDTH=$((COLUMNS - 3)); fi
LIVE_DIRTY=0
ACTIVE_LOG=''
RUNNER_ERROR_LOG=''
START_EPOCH=$SECONDS

paint() { local color="$1" text="$2"; printf '%s%s%s' "$color" "$text" "$RESET"; }
fill() { local char="$1" count="$2"; REPLY=''; ((count > 0)) || return 0; printf -v REPLY '%*s' "$count" ''; REPLY="${REPLY// /$char}"; }

print_frame_top() {
    local label="${1:-}" trailing="${2:-}" body remaining
    printf '  %s' "$C_FRAME$TL"
    if [[ -z "$label" ]]; then
        fill "$H" "$INNER"; printf '%s%s\n' "$REPLY" "$TR$RESET"
        return
    fi
    body="$H $label"
    paint "$C_BRAND" "$body"
    if [[ -n "$trailing" ]]; then
        printf '  '
        paint "$C_MUTED" "$trailing "
        body+="  $trailing "
    else
        printf ' '
        body+=' '
    fi
    remaining=$((INNER - ${#body}))
    ((remaining < 0)) && remaining=0
    fill "$H" "$remaining"; local filler="$REPLY"
    printf '%s%s\n' "$filler" "$C_FRAME$TR$RESET"
}

print_frame_bottom() {
    printf '  %s' "$C_FRAME$BL"
    fill "$H" "$INNER"
    printf '%s%s%s\n' "$REPLY" "$BR" "$RESET"
}

print_panel_line() {
    local text="${1:-}" color="${2:-$C_TEXT}" budget="$INNER"
    if ((${#text} > budget)); then
        if ((budget >= 3)); then text="${text:0:$((budget - 2))}.."; else text="${text:0:budget}"; fi
    fi
    local padding=$((budget - ${#text}))
    printf '  %s' "$C_FRAME$V"
    paint "$color" "$text"
    fill ' ' "$padding"; printf '%s%s\n' "$REPLY" "$C_FRAME$V$RESET"
}

print_identity() {
    printf '\n'
    print_frame_top
    local title='  C L O R I N E   ' subtitle='BENCHMARK STUDIO' tag='JMH 1.37'
    local gap=$((INNER - ${#title} - ${#subtitle} - ${#tag} - 1))
    ((gap < 1)) && gap=1
    printf '  %s' "$C_FRAME$V"
    paint "$C_BRAND" "$title"
    paint "$C_STRONG" "$subtitle"
    fill ' ' "$gap"; printf '%s' "$REPLY"; paint "$C_MUTED" "$tag"; printf ' %s%s\n' "$C_FRAME$V" "$RESET"
    print_panel_line " in-memory L1 + on-disk L2 $MD pure Java" "$C_MUTED"
    print_frame_bottom
    printf '\n'
}

print_key_values() {
    local column_width=23 i label value gap
    local count=$(($# / 2))
    if ((count == 1)); then
        label="$1"; value="$2"
        if ((2 + ${#label} + 1 + ${#value} > WIDTH)); then
            printf '  '; paint "$C_MUTED" "$label"; printf '\n'
            printf '    '; paint "$C_STRONG" "$value"; printf '\n'
            return
        fi
    fi
    for ((i=0; i<count; i++)); do
        label="${1}"; value="${2}"; shift 2
        printf '  '
        paint "$C_MUTED" "$label "
        paint "$C_STRONG" "$value"
        if ((i < count - 1)); then
            gap=$((column_width - ${#label} - ${#value}))
            ((gap < 1)) && gap=1
            fill ' ' "$gap"; printf '%s' "$REPLY"
        fi
    done
    printf '\n'
}

format_elapsed() {
    local seconds="$1" hours minutes remainder
    hours=$((seconds / 3600)); minutes=$(((seconds % 3600) / 60)); remainder=$((seconds % 60))
    printf '%02d:%02d:%02d' "$hours" "$minutes" "$remainder"
}

print_step() {
    local state="$1" index="$2" total="$3" title="$4" detail="$5" duration="$6"
    local glyph="$CHECK" color="$C_OK" chip="[$index/$total]" fixed room gap
    case "$state" in run) glyph="$NOW"; color="$C_BRAND" ;; fail) glyph="$CROSS"; color="$C_BAD" ;; esac
    fixed=$((2 + 1 + 2 + ${#chip} + 2 + 16 + 2))
    room=$((WIDTH - fixed - ${#duration}))
    if ((${#detail} > room)); then if ((room < 4)); then detail=''; else detail="${detail:0:$((room - 1))}"; fi; fi
    gap=$((WIDTH - fixed - ${#detail} - ${#duration})); ((gap < 1)) && gap=1
    printf '  '
    paint "$color" "$glyph"; printf '  '
    paint "$C_BRAND" "$chip"; printf '  '
    paint "$C_STRONG" "$(printf '%-16s' "$title")"; printf '  '
    paint "$C_MUTED" "$detail"; fill ' ' "$gap"; printf '%s' "$REPLY"
    paint "$color" "$duration"; printf '\n'
}

split_wrap() {
    local text="$1" max_width="$2" lead="$3" kind="$4" word current='' indent='  '
    local -a words
    read -r -a words <<< "$text"
    for word in "${words[@]}"; do
        if [[ -z "$current" ]]; then current="$word"
        elif ((${#current} + 1 + ${#word} <= max_width)); then current+=" $word"
        else
            if [[ "$kind" == warn ]]; then paint "$C_WARN" "$lead$current"; else paint "$C_MUTED" "$lead$current"; fi
            printf '\n'; lead="$indent"; current="$word"
        fi
    done
    if [[ -n "$current" ]]; then if [[ "$kind" == warn ]]; then paint "$C_WARN" "$lead$current"; else paint "$C_MUTED" "$lead$current"; fi; printf '\n'; fi
}

print_note() {
    local text="$1" kind="${2:-muted}" lead='  '
    if [[ "$kind" == warn ]]; then lead="  ! "; fi
    split_wrap "$text" "$((WIDTH - ${#lead}))" "$lead" "$kind"
}

print_menu_choice() {
    local label="$1" hint="$2" selected="$3" label_width="$4"
    local marker_color="$C_MUTED" label_color="$C_TEXT" marker_text=' '
    local label_field padding body_length
    if [[ "$selected" == 1 ]]; then
        marker_color="$C_BRAND"; label_color="$C_STRONG"; marker_text="$NOW"
    fi
    printf -v label_field "%-${label_width}s " "$label"
    body_length=$((1 + ${#marker_text} + 2 + ${#label_field} + ${#hint}))
    padding=$((INNER - body_length)); ((padding < 0)) && padding=0
    printf '  %s' "$C_FRAME$V"
    paint "$marker_color" " $marker_text  "
    paint "$label_color" "$label_field"
    paint "$C_MUTED" "$hint"
    fill ' ' "$padding"; printf '%s%s\n' "$REPLY" "$C_FRAME$V$RESET"
}

supports_arrow_picker() {
    [[ -t 0 && -t 1 && -n "${TERM:-}" && "${TERM:-dumb}" != dumb ]] || return 1
    command -v tput >/dev/null 2>&1 || return 1
    tput cup 0 0 >/dev/null 2>&1
}

select_benchmark_type() {
    local selected=0 moved=0 key='' sequence='' choice='' label
    [[ "$THREADS" == 8 ]] && selected=1
    print_frame_top 'SELECT BENCHMARK TYPE'
    print_panel_line ' Choose how many JMH worker threads to use.'
    print_panel_line ''
    if supports_arrow_picker; then
        print_menu_choice 'Single threaded' '1 worker thread for every workload' "$((selected == 0))" 18
        print_menu_choice 'Multi Threaded' '8 worker threads for every workload' "$((selected == 1))" 18
        print_panel_line ''
        print_panel_line '  UP / DOWN  move    ENTER  confirm    1 / 2  shortcut' "$C_MUTED"
        print_frame_bottom
        while true; do
            key=''; sequence=''
            IFS= read -r -s -n 1 key || key=''
            moved=0
            case "$key" in
                $'\x1b')
                    IFS= read -r -s -n 2 sequence || sequence=''
                    case "$sequence" in '[A') if ((selected != 0)); then selected=0; moved=1; fi ;;
                                        '[B') if ((selected != 1)); then selected=1; moved=1; fi ;;
                    esac
                    ;;
                '') break ;;
                1|s|S) selected=0; break ;;
                2|m|M) selected=1; break ;;
            esac
            if ((moved)); then
                printf '\033[5A\033[2K\r'
                print_menu_choice 'Single threaded' '1 worker thread for every workload' "$((selected == 0))" 18
                printf '\033[2K\r'
                print_menu_choice 'Multi Threaded' '8 worker threads for every workload' "$((selected == 1))" 18
                printf '\033[3B'
            fi
        done
        printf '\033[5A\033[2K\r'
        print_menu_choice 'Single threaded' '1 worker thread for every workload' "$((selected == 0))" 18
        printf '\033[2K\r'
        print_menu_choice 'Multi Threaded' '8 worker threads for every workload' "$((selected == 1))" 18
        printf '\033[3B'
        [[ "$selected" == 1 ]] && THREADS=8 || THREADS=1
    else
        print_panel_line ' 1  Single threaded    1 worker thread for every workload' "$C_STRONG"
        print_panel_line ' 2  Multi Threaded     8 worker threads for every workload' "$C_TEXT"
        print_panel_line ''
        print_panel_line '  1 / s  single    2 / m  multi    ENTER  confirm default' "$C_MUTED"
        print_frame_bottom
        while true; do
            if [[ "$THREADS" == 8 ]]; then choice=2; else choice=1; fi
            read -r -p "  Select 1 or 2 [$choice]: " choice || choice=''
            case "${choice,,}" in
                '') break ;;
                1|s) THREADS=1; break ;;
                2|m) THREADS=8; break ;;
                *) print_note 'Enter 1 or 2, or press ENTER to keep the default.' ;;
            esac
        done
    fi
    label='Single threaded'; [[ "$THREADS" == 8 ]] && label='Multi Threaded'
    printf '\n  '; paint "$C_OK" "$CHECK"; paint "$C_STRONG" "  $label"; printf '\n\n'
}

select_benchmark_mode() {
    local selected=0 moved=0 key='' sequence='' choice='' label hint
    [[ "$MODE" == sample ]] && selected=1
    print_frame_top 'MEASUREMENT MODE'
    print_panel_line ' How should the workloads be measured?'
    print_panel_line ''
    if supports_arrow_picker; then
        print_menu_choice 'Throughput' 'ops/s · operations completed per second' "$((selected == 0))" 13
        print_menu_choice 'Sampled' 'ns/op · latency percentiles p50 p95 p99' "$((selected == 1))" 13
        print_panel_line ''
        print_panel_line '  UP / DOWN  move    ENTER  confirm    t / s  shortcut' "$C_MUTED"
        print_frame_bottom
        while true; do
            key=''; sequence=''
            IFS= read -r -s -n 1 key || key=''
            moved=0
            case "$key" in
                $'\x1b')
                    IFS= read -r -s -n 2 sequence || sequence=''
                    case "$sequence" in '[A') if ((selected != 0)); then selected=0; moved=1; fi ;;
                                        '[B') if ((selected != 1)); then selected=1; moved=1; fi ;;
                    esac
                    ;;
                '') break ;;
                1|t|T) selected=0; break ;;
                2|s|S) selected=1; break ;;
            esac
            if ((moved)); then
                printf '\033[5A\033[2K\r'
                print_menu_choice 'Throughput' 'ops/s · operations completed per second' "$((selected == 0))" 13
                printf '\033[2K\r'
                print_menu_choice 'Sampled' 'ns/op · latency percentiles p50 p95 p99' "$((selected == 1))" 13
                printf '\033[3B'
            fi
        done
        printf '\033[5A\033[2K\r'
        print_menu_choice 'Throughput' 'ops/s · operations completed per second' "$((selected == 0))" 13
        printf '\033[2K\r'
        print_menu_choice 'Sampled' 'ns/op · latency percentiles p50 p95 p99' "$((selected == 1))" 13
        printf '\033[3B'
        [[ "$selected" == 1 ]] && MODE=sample || MODE=thrpt
    else
        print_panel_line ' 1  Throughput     ops/s · operations completed per second' "$C_STRONG"
        print_panel_line ' 2  Sampled        ns/op · latency percentiles p50 p95 p99' "$C_TEXT"
        print_panel_line ''
        print_panel_line '  1 / t  throughput    2 / s  sampled    ENTER  confirm default' "$C_MUTED"
        print_frame_bottom
        while true; do
            choice=1; [[ "$MODE" == sample ]] && choice=2
            read -r -p "  Select 1 or 2 [$choice]: " choice || choice=''
            case "${choice,,}" in
                '') break ;;
                1|t) MODE=thrpt; break ;;
                2|s) MODE=sample; break ;;
                *) print_note 'Enter 1 or 2, or press ENTER to keep the default.' ;;
            esac
        done
    fi
    label='Throughput'; hint='ops/s · operations completed per second'
    [[ "$MODE" == sample ]] && { label='Sampled'; hint='ns/op · latency percentiles p50 p95 p99'; }
    printf '\n  '; paint "$C_OK" "$CHECK  "; paint "$C_STRONG" "$label"; paint "$C_MUTED" "  $hint"; printf '\n\n'
}

clear_live() {
    if ((LIVE && LIVE_DIRTY)); then printf '\r\033[2K'; LIVE_DIRTY=0; fi
}

update_live() {
    ((LIVE)) || return 0
    local kind="$1" index="$2" total="$3" title="$4" log="$5" frame="$6" elapsed="$7"
    local spinner="${SPIN[$((frame % ${#SPIN[@]}))]}" line chip percent='0' workload='' detail=''
    chip="[$index/$total]"
    if [[ "$kind" == jmh ]]; then
        percent="$(sed -n 's/^# Run progress:[[:space:]]*\([0-9.]*\)%.*/\1/p' "$log" 2>/dev/null | tail -n 1)"
        [[ -n "$percent" ]] || percent=0
        workload="$(sed -n 's/^# Benchmark:[[:space:]]*//p' "$log" 2>/dev/null | tail -n 1 | awk -F. '{print $NF}')"
        case "$workload" in
            memoryRead) workload='Memory read' ;;
            diskRead) workload='Disk read' ;;
            mix) workload='Mix 75R/25W' ;;
            diskWrite) workload='Disk write' ;;
        esac
        detail="$(grep -E '^# Warmup Iteration|^Iteration ' "$log" 2>/dev/null | tail -n 1 | sed -E 's/^# Warmup Iteration[[:space:]]*/warmup /; s/^Iteration[[:space:]]*/iteration /')"
        local eta
        eta="$(sed -n 's/^# Run progress:.*ETA[[:space:]]*\(.*\)/\1/p' "$log" 2>/dev/null | tail -n 1 | sed 's/[.]$//')"
        [[ -n "$eta" ]] && detail="ETA $eta"
        local filled=$(( $(awk -v p="$percent" 'BEGIN { n=int(p*22/100+0.5); if(n<0)n=0; if(n>22)n=22; print n }') ))
        fill "$FULL" "$filled"; local bar="$REPLY"; fill "$EMPTY" "$((22-filled))"; local rest="$REPLY"
        line="  $spinner  $chip  [$bar$rest]  $(printf '%3.0f' "$percent")%  ${workload:-starting}  $MD ${detail:-running}"
    else
        line="  $spinner  $chip  $(printf '%-14s' "$title")  resolving dependencies    $elapsed"
    fi
    line="${line:0:$LIVE_WIDTH}"
    printf '\r\033[2K%s' "$C_TEXT$line$RESET"
    LIVE_DIRTY=1
}

run_logged() {
    local kind="$1" index="$2" total="$3" title="$4" log="$5"
    shift 5
    ACTIVE_LOG="$log"
    local start=$SECONDS frame=0 status=0
    "$@" >"$log" 2>&1 &
    local pid=$!
    while kill -0 "$pid" 2>/dev/null; do
        update_live "$kind" "$index" "$total" "$title" "$log" "$frame" "$(format_elapsed "$((SECONDS-start))")"
        frame=$((frame + 1))
        sleep 0.15
    done
    wait "$pid" || status=$?
    clear_live
    RUN_LAST_ELAPSED=$((SECONDS - start))
    return "$status"
}

format_path() {
    local path="$1"
    if [[ "$path" == "$SCRIPT_DIR"/* ]]; then printf '%s' "${path#"$SCRIPT_DIR"/}"; else printf '%s' "$path"; fi
}

pause_if_requested() {
    if ((INTERACTIVE && !NO_PAUSE)); then read -r -p '  Press ENTER to close' _ || true; fi
}

failure_hint() {
    local log="$1" hint=''
    [[ -f "$log" ]] || return 0
    if grep -Eqi 'UnknownHostException|Could not resolve host|Temporary failure in name resolution|Name or service not known' "$log"; then
        hint='Gradle distribution or dependency download failed; check DNS and network access.'
    elif grep -Eqi 'JAVA_HOME is set to an invalid directory|No such file or directory.*java|javac.*not found' "$log"; then
        hint='Select a complete JDK 21+ installation, not a JRE.'
    elif grep -Eqi 'Permission denied' "$log"; then
        hint='Check executable permissions and write access to the project/build directories.'
    elif grep -Eqi 'Could not resolve|Could not GET|Could not HEAD' "$log"; then
        hint='A dependency could not be downloaded; check network access or repository availability.'
    fi
    printf '%s' "$hint"
}

# JMH JSON is canonical. Python 3 is used only to parse that report, export CSV,
# and format the results panel; it does not participate in benchmark measurements.
render_results() {
    local json_path="$1" result_path="$2"
    python3 - "$json_path" "$result_path" "$MODE" "$RESULT_FORMAT" "$UNICODE" "$USE_COLOR" "$PLUS_MINUS" "$FULL" "$HALF" "$EMPTY" "$C_FRAME" "$C_BRAND" "$C_STRONG" "$C_MUTED" "$C_TEXT" "$RESET" <<'PY'
import csv
import json
import math
import sys

(json_path, result_path, mode, result_format, unicode_flag, color_flag,
 plus_minus, full, half, empty, c_frame, c_brand, c_strong,
 c_muted, c_text, reset) = sys.argv[1:]

with open(json_path, "r", encoding="utf-8") as stream:
    source_rows = json.load(stream)
if not isinstance(source_rows, list) or not source_rows:
    raise SystemExit("JMH produced no results. Check the benchmark filter.")

names = {
    "memoryRead": "Memory read",
    "diskRead": "Disk read",
    "mix": "Mix 75R/25W",
    "diskWrite": "Disk write",
}
order = {name: i for i, name in enumerate(("Memory read", "Disk read", "Mix 75R/25W", "Disk write"))}
rows = []
for row in source_rows:
    benchmark = str(row.get("benchmark", "")).rsplit(".", 1)[-1]
    display = names.get(benchmark, benchmark)
    metric = row.get("primaryMetric") or {}
    score = float(metric.get("score", 0.0))
    raw_error = metric.get("scoreError")
    try:
        error = float(raw_error)
        relative = (error / score * 100.0) if score > 0 and math.isfinite(error) else None
    except (TypeError, ValueError):
        relative = None
    percentiles = metric.get("scorePercentiles") or {}
    rows.append({
        "benchmark": benchmark,
        "name": display,
        "mode": str(row.get("mode", mode)),
        "threads": row.get("threads", ""),
        "forks": row.get("forks", ""),
        "measurementIterations": row.get("measurementIterations", ""),
        "score": score,
        "scoreError": raw_error if raw_error is not None else "",
        "unit": str(metric.get("scoreUnit", "")),
        "payload": (row.get("params") or {}).get("payloadBytes", ""),
        "relative": relative,
        "p50": percentiles.get("50.0"),
        "p95": percentiles.get("95.0"),
        "p99": percentiles.get("99.0"),
    })
rows.sort(key=lambda item: order.get(item["name"], 99))

if result_format == "csv":
    with open(result_path, "w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=[
            "Benchmark", "Mode", "Threads", "Forks", "MeasurementIterations",
            "Score", "Score Error (99.9%)", "Unit", "Param: payloadBytes",
        ])
        writer.writeheader()
        for row in rows:
            writer.writerow({
                "Benchmark": row["benchmark"], "Mode": row["mode"],
                "Threads": row["threads"], "Forks": row["forks"],
                "MeasurementIterations": row["measurementIterations"],
                "Score": repr(row["score"]),
                "Score Error (99.9%)": row["scoreError"], "Unit": row["unit"],
                "Param: payloadBytes": row["payload"],
            })

use_color = color_flag == "1"
unicode = unicode_flag == "1"
width = 72

def paint(color: str, text: str) -> str:
    return f"{color}{text}{reset}" if use_color and color else text

def fill(char: str, count: int) -> str:
    return char * max(0, count)

def panel_top(label: str, trailing: str = "") -> None:
    body = "─ " + label
    suffix = ("  " + trailing + " ") if trailing else " "
    print("  " + paint(c_frame, "╭" if unicode else "+") +
          paint(c_brand, body) + paint(c_muted, suffix) +
          paint(c_frame, fill("─" if unicode else "-", width - len(body + suffix))) +
          paint(c_frame, "╮" if unicode else "+"))

def panel_line(text: str, color: str = "") -> None:
    text = text[:width]
    padded = text + " " * (width - len(text))
    print("  " + paint(c_frame, "│" if unicode else "|") +
          paint(color or c_text, padded) + paint(c_frame, "│" if unicode else "|"))

def panel_segments(segments) -> None:
    remaining = width
    output = []
    for color, text in segments:
        if remaining <= 0:
            break
        text = str(text)
        if len(text) > remaining:
            text = text[:max(0, remaining - 2)] + (".." if remaining >= 3 else "")
        output.append(paint(color, text))
        remaining -= len(text)
    output.append(" " * remaining)
    print("  " + paint(c_frame, "│" if unicode else "|") +
          "".join(output) + paint(c_frame, "│" if unicode else "|"))

def frame_bottom() -> None:
    print("  " + paint(c_frame, "╰" if unicode else "+") +
          paint(c_frame, fill("─" if unicode else "-", width)) +
          paint(c_frame, "╯" if unicode else "+"))

def format_count(value: float) -> str:
    if value >= 100:
        return f"{value:,.0f}"
    if value >= 1:
        return f"{value:,.2f}"
    if value >= 0.001 or value == 0:
        return f"{value:,.3f}"
    scientific = f"{value:.2e}"
    mantissa, exponent = scientific.split("e", 1)
    mantissa = mantissa.rstrip("0").rstrip(".")
    return f"{mantissa}e{int(exponent):+d}"

def format_quantity(value: float, unit: str, field_width: int = 14) -> str:
    text = format_count(value) + " " + unit
    if len(text) <= field_width:
        return text
    for suffix, divisor in (("G", 1_000_000_000.0), ("M", 1_000_000.0), ("k", 1_000.0)):
        if value >= divisor:
            compact = f"{value / divisor:,.2f}{suffix} {unit}"
            if len(compact) <= field_width:
                return compact
    return text

scores = [row["score"] for row in rows]
largest = max(scores)
smallest = min(scores)
scale = 1.0
unit = rows[0]["unit"]
if unit == "s/op":
    if largest < 0.000001:
        scale, unit = 1_000_000_000.0, "ns/op"
    elif largest < 0.001:
        scale, unit = 1_000_000.0, "us/op"
    elif largest < 1:
        scale, unit = 1_000.0, "ms/op"
elif unit == "ops/s":
    unit = "ops/sec"
higher_is_better = mode == "thrpt"
best = (largest if higher_is_better else smallest) * scale
worst = (smallest if higher_is_better else largest) * scale
spread = (best / worst if higher_is_better else worst / best) if best > 0 and worst > 0 else 1.0
span = math.log10(spread) if spread > 0 else 0.0
bar_width = 26

print()
panel_top("RESULTS", "bars are log scale")
heading = "THROUGHPUT" if higher_is_better else "LATENCY"
panel_line(" " + "WORKLOAD".ljust(18) + heading.rjust(14) + " " + "CI".rjust(9) + "  ", c_muted)
for row in rows:
    score = row["score"] * scale
    units = float(bar_width)
    if span > 0 and score > 0 and best > 0:
        ratio = (best / score) if higher_is_better else (score / best)
        ratio = max(1.0, ratio)
        units = bar_width - round((bar_width - 1) * (math.log10(ratio) / span))
    units = max(0, min(bar_width, units))
    whole = int(math.floor(units))
    fraction = units - whole
    bar = full * whole
    used = whole
    if fraction >= 0.5 and used < bar_width:
        bar += half
        used += 1
    bar += empty * (bar_width - used)

    relative = row["relative"]
    ci = "--"
    if relative is not None:
        if relative >= 9999.5:
            ci = ">9999%"
        elif relative >= 100:
            ci = f"{relative:.0f}%"
        else:
            ci = f"{relative:.1f}%"
        ci = plus_minus + ci
    name = row["name"][:18]
    score_text = format_quantity(score, unit)
    panel_segments([
        (c_frame, " "), (c_strong, name.ljust(18)),
        (c_strong, score_text.rjust(14)), (c_frame, " "),
        (c_muted, ci.rjust(9)), (c_frame, "  "),
        (c_brand, bar), (c_frame, " "),
    ])

    if mode == "sample" and row["p50"] is not None:
        parts = ["  p50 " + format_count(float(row["p50"]) * scale)]
        if row["p95"] is not None:
            parts.extend(["  " + ("·" if unicode else ".") + "  p95 " + format_count(float(row["p95"]) * scale)])
        if row["p99"] is not None:
            parts.extend(["  " + ("·" if unicode else ".") + "  p99 " + format_count(float(row["p99"]) * scale)])
        panel_line("".join(parts) + " " + unit, c_muted)
frame_bottom()
print()
lead = "higher is better" if higher_is_better else "lower is better"
marker = full
print("  " + paint(c_brand, marker + " ") + paint(c_muted, lead + "    " + marker + " CI is the 99.9% half-width"))
PY
}

# Resolve and validate a full JDK. The PowerShell runner also requires javac, not
# merely a Java runtime, because Gradle compiles the JMH harness before execution.
if [[ -n "$JAVA_HOME_ARG" ]]; then
    JAVA_HOME_RESOLVED="$JAVA_HOME_ARG"
else
    if [[ -n "${JAVA_HOME:-}" ]]; then
        JAVA_HOME_RESOLVED="$JAVA_HOME"
    else
        JAVAC_PATH="$(command -v javac 2>/dev/null || true)"
        [[ -n "$JAVAC_PATH" ]] || fail 'A full JDK 21+ is required. Set JAVA_HOME or install javac.'
        JAVAC_PATH="$(readlink -f "$JAVAC_PATH" 2>/dev/null || printf '%s' "$JAVAC_PATH")"
        JAVA_HOME_RESOLVED="$(cd -- "$(dirname -- "$JAVAC_PATH")/.." && pwd -P)"
    fi
fi
[[ -d "$JAVA_HOME_RESOLVED" ]] || fail "JDK directory does not exist: $JAVA_HOME_RESOLVED"
JAVA_BIN="$JAVA_HOME_RESOLVED/bin/java"
JAVAC_BIN="$JAVA_HOME_RESOLVED/bin/javac"
[[ -x "$JAVA_BIN" && -x "$JAVAC_BIN" ]] || fail "A full JDK is required. Expected bin/java and bin/javac under: $JAVA_HOME_RESOLVED"
export JAVA_HOME="$JAVA_HOME_RESOLVED"
JAVA_VERSION_TEXT="$("$JAVA_BIN" -version 2>&1)" || fail 'Java version check failed.'
JAVAC_VERSION_TEXT="$("$JAVAC_BIN" -version 2>&1)" || fail 'Javac version check failed.'
JAVA_MAJOR="$(printf '%s\n%s\n' "$JAVA_VERSION_TEXT" "$JAVAC_VERSION_TEXT" | sed -nE 's/.*version "?([0-9]+).*/\1/p; s/^javac ([0-9]+).*/\1/p' | head -n 1)"
[[ -n "$JAVA_MAJOR" ]] || fail "Could not determine JDK version: $JAVA_VERSION_TEXT"
((JAVA_MAJOR >= 21)) || fail "Clorine requires JDK 21 or newer; selected JDK is $JAVA_MAJOR."
JAVA_VERSION="$(printf '%s\n' "$JAVA_VERSION_TEXT" | sed -nE 's/.*version "([^"]+)".*/\1/p' | head -n 1)"
[[ -n "$JAVA_VERSION" ]] || JAVA_VERSION="$JAVA_MAJOR"
command -v python3 >/dev/null 2>&1 || fail 'Python 3 is required to parse JMH JSON and export the dashboard results.'
[[ -f "$SCRIPT_DIR/gradlew" && -f "$SCRIPT_DIR/gradle/wrapper/gradle-wrapper.jar" ]] || fail 'Gradle wrapper files are missing from the project.'

# Prompt only when a parameter was not explicitly supplied and both input/output
# are terminals. Redirected/CI runs use the same defaults as the PowerShell runner.
if ((INTERACTIVE && !THREADS_SET)); then select_benchmark_type; fi
if ((INTERACTIVE && !MODE_SET)); then select_benchmark_mode; fi

THREADS_LABEL="$THREADS threads"; [[ "$THREADS" == 1 ]] && THREADS_LABEL='1 thread'
case "$THREADS" in 1) BENCHMARK_TYPE_LABEL='Single threaded' ;; 8) BENCHMARK_TYPE_LABEL='Multi Threaded' ;; *) BENCHMARK_TYPE_LABEL='Custom' ;; esac
FORKS_LABEL="$FORKS forks"; [[ "$FORKS" == 1 ]] && FORKS_LABEL='1 fork'
PAYLOAD_LABEL="$(python3 -c 'import sys; print(f"{int(sys.argv[1]):,} B")' "$PAYLOAD_BYTES")"
MODE_LABEL="$MODE"
case "$MODE" in thrpt) MODE_LABEL='throughput' ;; avgt) MODE_LABEL='average time' ;; sample) MODE_LABEL='sampling' ;; ss) MODE_LABEL='single shot' ;; esac

print_identity
print_key_values 'Java' "$JAVA_VERSION" 'Gradle' '9.6.0' 'Threads' "$THREADS_LABEL"
print_key_values 'Benchmark type' "$BENCHMARK_TYPE_LABEL" 'Forks' "$FORKS_LABEL"
print_key_values 'Mode' "$MODE_LABEL" 'Payload' "$PAYLOAD_LABEL" 'GC profiler' "$([[ $GC == 1 ]] && printf true || printf false)"
WARMUP_LABEL='no warmup'; ((WARMUP > 0)) && WARMUP_LABEL="$WARMUP warmup x $WARMUP_TIME"
print_key_values 'Iterations' "$WARMUP_LABEL  $MD  $ITERATIONS measured x $MEASUREMENT_TIME"
print_key_values 'Workloads' "$INCLUDE"
printf '\n'

if [[ "$RESULTS_DIRECTORY" != /* ]]; then RESULTS_DIRECTORY="$SCRIPT_DIR/$RESULTS_DIRECTORY"; fi
mkdir -p "$RESULTS_DIRECTORY" || fail "Could not create results directory: $RESULTS_DIRECTORY"
STAMP="$(date '+%Y%m%d-%H%M%S-%3N')-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
BASE="$RESULTS_DIRECTORY/jmh-$STAMP"
JSON_PATH="$BASE.json"
if [[ "$RESULT_FORMAT" == csv ]]; then RESULT_PATH="$BASE.csv"; else RESULT_PATH="$JSON_PATH"; fi
BUILD_LOG="$BASE-build.log"
RUN_LOG="$BASE.log"
RUNNER_ERROR_LOG="$BASE-ui-error.log"

TOTAL_STEPS=2
if run_logged build 1 "$TOTAL_STEPS" 'Build harness' "$BUILD_LOG" bash "$SCRIPT_DIR/gradlew" --console=plain --stacktrace jmhJar; then
    print_step ok 1 "$TOTAL_STEPS" 'Build harness' 'compiled and packaged' "$(format_elapsed "$RUN_LAST_ELAPSED")"
else
    BUILD_STATUS=$?
    print_step fail 1 "$TOTAL_STEPS" 'Build harness' 'build failed' "$(format_elapsed "$RUN_LAST_ELAPSED")"
    FAILURE_HINT="$(failure_hint "$BUILD_LOG")"
    print_frame_top 'RUN STOPPED'
    print_panel_line " $CROSS  Gradle could not build the benchmark harness" "$C_WARN"
    [[ -n "$FAILURE_HINT" ]] && print_panel_line " ! $FAILURE_HINT" "$C_MUTED"
    print_frame_bottom
    printf '\n  '; paint "$C_MUTED" 'diagnostics '; paint "$C_STRONG" "$(format_path "$BUILD_LOG")"; printf '\n\n'
    pause_if_requested
    exit "$BUILD_STATUS"
fi

JMH_JAR="$SCRIPT_DIR/build/libs/clorine-benchmarks.jar"
if [[ ! -f "$JMH_JAR" ]]; then
    print_frame_top 'RUN STOPPED'; print_panel_line ' Benchmark JAR was not created.' "$C_BAD"; print_frame_bottom
    pause_if_requested
    exit 1
fi
JMH_ARGS=( -jar "$JMH_JAR" "$INCLUDE" -wi "$WARMUP" -i "$ITERATIONS" -w "$WARMUP_TIME"
    -r "$MEASUREMENT_TIME" -t "$THREADS" -f "$FORKS" -p "payloadBytes=$PAYLOAD_BYTES"
    -bm "$MODE" -v NORMAL -rf json -rff "$JSON_PATH" -foe true )
((GC)) && JMH_ARGS+=( -prof gc )

if run_logged jmh 2 "$TOTAL_STEPS" 'Run workloads' "$RUN_LOG" "$JAVA_BIN" "${JMH_ARGS[@]}"; then
    if [[ ! -s "$JSON_PATH" ]]; then
        print_frame_top 'RUN STOPPED'; print_panel_line ' JMH finished without producing its JSON report.' "$C_BAD"; print_frame_bottom
        printf '\n  '; paint "$C_MUTED" 'diagnostics '; paint "$C_STRONG" "$(format_path "$RUN_LOG")"; printf '\n\n'
        pause_if_requested
        exit 1
    fi
    if ! WORKLOAD_COUNT="$(python3 -c 'import json,sys; rows=json.load(open(sys.argv[1], encoding="utf-8")); assert isinstance(rows,list) and rows; print(len(rows))' "$JSON_PATH" 2>"$RUNNER_ERROR_LOG")"; then
        print_frame_top 'RUN STOPPED'; print_panel_line ' JMH produced an invalid or empty JSON report.' "$C_BAD"; print_frame_bottom
        printf '\n  '; paint "$C_MUTED" 'runner error '; paint "$C_STRONG" "$(format_path "$RUNNER_ERROR_LOG")"; printf '\n\n'
        pause_if_requested
        exit 1
    fi
    WORKLOAD_LABEL="$WORKLOAD_COUNT workloads measured"; [[ "$WORKLOAD_COUNT" == 1 ]] && WORKLOAD_LABEL='1 workload measured'
    print_step ok 2 "$TOTAL_STEPS" 'Run workloads' "$WORKLOAD_LABEL" "$(format_elapsed "$RUN_LAST_ELAPSED")"
else
    RUN_STATUS=$?
    print_step fail 2 "$TOTAL_STEPS" 'Run workloads' 'benchmark failed' "$(format_elapsed "$RUN_LAST_ELAPSED")"
    FAILURE_HINT="$(failure_hint "$RUN_LOG")"
    print_frame_top 'RUN STOPPED'
    print_panel_line " $CROSS  JMH benchmark execution failed" "$C_WARN"
    [[ -n "$FAILURE_HINT" ]] && print_panel_line " ! $FAILURE_HINT" "$C_MUTED"
    print_frame_bottom
    printf '\n  '; paint "$C_MUTED" 'diagnostics '; paint "$C_STRONG" "$(format_path "$RUN_LOG")"; printf '\n\n'
    pause_if_requested
    exit "$RUN_STATUS"
fi

if ! render_results "$JSON_PATH" "$RESULT_PATH" 2>"$RUNNER_ERROR_LOG"; then
    [[ -s "$RUNNER_ERROR_LOG" ]] || printf 'Dashboard result parsing failed.\n' >"$RUNNER_ERROR_LOG"
    print_frame_top 'RUN STOPPED'
    print_panel_line ' Could not parse the JMH JSON report.' "$C_BAD"
    print_frame_bottom
    printf '\n  '; paint "$C_MUTED" 'runner error '; paint "$C_STRONG" "$(format_path "$RUNNER_ERROR_LOG")"; printf '\n\n'
    pause_if_requested
    exit 1
fi

print_note 'L2 reads may be served from the OS page cache; Disk write waits for each durability barrier, while Mix (75% read / 25% write) batches write flush barriers.' warn
print_note 'Short runs are smoke tests, not performance baselines.' warn
printf '\n'
fill "$H" "$((WIDTH - 2))"; paint "$C_MUTED" "  $REPLY"; printf '\n'
printf '  '; paint "$C_OK" "$CHECK  "; paint "$C_MUTED" 'complete in '; paint "$C_STRONG" "$(format_elapsed "$((SECONDS-START_EPOCH))")"; printf '\n'
printf '\n'
print_key_values 'report' "$(format_path "$RESULT_PATH")"
if [[ "$RESULT_FORMAT" == csv ]]; then print_key_values 'raw json' "$(format_path "$JSON_PATH")"; fi
print_key_values 'build log' "$(format_path "$BUILD_LOG")"
print_key_values 'run log' "$(format_path "$RUN_LOG")"
printf '\n'

pause_if_requested
exit 0
