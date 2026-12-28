#requires -Version 5.1
<#
.SYNOPSIS
    Clorine Benchmark Studio: a panel dashboard for the Gradle / JMH benchmark suite.
.DESCRIPTION
    Requires a full JDK 21+. Gradle and JMH output is written to log files and is never
    streamed onto the dashboard, so the screen only carries what a reader needs:
    what is running, how far along it is, and what it measured.

    With no -Threads passed, an interactive run asks which benchmark type to use:
    Single threaded (1 JMH worker) or Multi Threaded (8 JMH workers). Pass -Threads
    to select an exact worker count without prompting, which is useful for automation.

    With no -Mode passed, the script also asks which measurement to run (Throughput or
    Sampled). Pass -Mode to skip that question.

    Rendering degrades along three independent axes:
      -NoColor      no colour at all (NO_COLOR=1 in the environment does the same)
      -Ascii        ASCII glyphs instead of Unicode box drawing and bars
      -NoProgress   no live status line (selected automatically when output is redirected)
    Unicode is chosen only when the console output encoding is UTF-8, so legacy cmd.exe
    code pages fall back to ASCII automatically instead of printing garbage.
.PARAMETER Include
    JMH benchmark selection regex. Defaults to the four synchronous cache workloads.
.PARAMETER Mode
    thrpt (throughput), avgt (average time), sample (latency percentiles), ss (single shot).
    Passing this skips the interactive mode question; leave it out and pick at the prompt.
.PARAMETER Threads
    Exact JMH worker count. When omitted in an interactive console, the runner asks
    whether to use Single threaded (1) or Multi Threaded (8). Non-interactive runs
    default to 1. Pass this parameter to skip the concurrency prompt.
.PARAMETER ResultsDirectory
    Where the JSON/CSV reports, the build log, and the run log are written.
.PARAMETER Ascii
    Force ASCII glyphs. Useful for legacy consoles, CI capture, and screen readers.
.PARAMETER Gc
    Enable JMH's GC profiler (-prof gc) and display/export allocation and garbage-collection metrics.
.PARAMETER NoProgress
    Disable the live status line. Completed steps are still printed.
.PARAMETER NoColor
    Plain text output with no escape codes or console colours.
.EXAMPLE
    .\benchmark.ps1
.EXAMPLE
    .\benchmark.ps1 -NoPause
.EXAMPLE
    .\benchmark.ps1 -Include '.*memoryRead' -Threads 4 -Mode sample -NoPause
    .\benchmark.ps1 -Threads 8 -Mode thrpt -NoPause
.EXAMPLE
    .\benchmark.ps1 -Warmup 0 -Iterations 1 -MeasurementTime 100ms -Forks 1 -Ascii -NoPause
#>
[CmdletBinding()]
param(
    [string]$JavaHome = $env:JAVA_HOME,
    [string]$Include = 'com\.clorabase\.clorine\.benchmark\.ClorineBenchmark\.(memoryRead|diskRead|mix|diskWrite)',
    [ValidateRange(0, 1000)][int]$Warmup = 3,
    [ValidateRange(1, 1000)][int]$Iterations = 5,
    [ValidatePattern('^\d+(ns|us|ms|s|m|h)$')][string]$WarmupTime = '1s',
    [ValidatePattern('^\d+(ns|us|ms|s|m|h)$')][string]$MeasurementTime = '1s',
    [ValidateRange(1, 256)][int]$Threads = 1,
    [ValidateRange(1, 100)][int]$Forks = 2,
    [ValidateRange(1, 16777216)][int]$PayloadBytes = 1024,
    [ValidateSet('thrpt', 'avgt', 'sample', 'ss')][string]$Mode = 'thrpt',
    [ValidateSet('json', 'csv')][string]$ResultFormat = 'json',
    [string]$ResultsDirectory = 'build/benchmark-results',
    [switch]$Ascii,
    [switch]$Gc,
    [switch]$NoPause,
    [switch]$NoColor,
    [switch]$NoProgress
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false
$originalJavaHome = $env:JAVA_HOME
$exitCode = 0
$script:onWindows = [IO.Path]::DirectorySeparatorChar -eq [char]92
$script:activeLog = $null
$script:uiErrorLog = $null
$script:lastFailureLog = $null
$clock = [Diagnostics.Stopwatch]::StartNew()
$culture = [Globalization.CultureInfo]::InvariantCulture

# Dashboard geometry. Every rule, panel and table in this script is built from these
# three numbers so the layout stays aligned no matter which glyph set is active.
$script:width = 74        # full dashboard width; panels sit on a 2-space rail
$script:inner = 72        # width between a panel's vertical edges

# ---------------------------------------------------------------------------------
# Theme: colour roles, plus a Unicode and an ASCII glyph set with identical keys.
#   brand   section markers and progress        ok    a completed step
#   warn    caveats that change how you read    bad   failures only
#   text    values that matter                  muted metadata and hints
# ---------------------------------------------------------------------------------
$script:col = @{
    Frame = 'DarkMagenta'; Brand = 'Cyan'; Strong = 'White'; Text = 'Gray'
    Muted = 'DarkGray'; Ok = 'Green'; Warn = 'Yellow'; Bad = 'Red'
}

$script:unicode = $true
if ($Ascii -or $env:CLORINE_ASCII -eq '1' -or $env:TERM -eq 'dumb') {
    $script:unicode = $false
} else {
    try { if ([Console]::OutputEncoding.CodePage -ne 65001) { $script:unicode = $false } }
    catch { $script:unicode = $false }
}
if ($NoColor -or $env:NO_COLOR) { $script:useColor = $false } else { $script:useColor = $true }

if ($script:unicode) {
    $script:g = @{
        TL = [char]0x256D; TR = [char]0x256E; BL = [char]0x2570; BR = [char]0x256F
        H = [char]0x2500; V = [char]0x2502; MD = [char]0x00B7
        Check = [char]0x2714; Cross = [char]0x2717; Now = [char]0x203A
        Full = [char]0x2588; Half = [char]0x258C; Empty = [char]0x2591
        Up = [char]0x25B2; Times = [char]0x00D7; Warning = '!'
        UpArrow = [char]0x2191; DownArrow = [char]0x2193; Selected = [char]0x203A
        Spin = @([char]0x280B, [char]0x2819, [char]0x2839, [char]0x2838, [char]0x283C, [char]0x2834, [char]0x2826, [char]0x2827)
    }
} else {
    $script:g = @{
        TL = '+'; TR = '+'; BL = '+'; BR = '+'
        H = '-'; V = '|'; MD = '.'
        Check = 'v'; Cross = 'x'; Now = '>'
        Full = '#'; Half = '='; Empty = '.'
        Up = '^'; Times = 'x'; Warning = '!'
        UpArrow = 'up'; DownArrow = 'down'; Selected = '>'
        Spin = @('|', '/', '-', [string][char]92)
    }
}

# ---------------------------------------------------------------------------------
# Output primitives
# ---------------------------------------------------------------------------------
function New-Fill {
    param([string]$Char, [int]$Count)
    if ($Count -le 0) { return '' }
    return $Char * $Count
}
function Write-Ui {
    param([string]$Text = '', [string]$Color = 'Gray')
    if ($script:useColor) { Write-Host $Text -ForegroundColor $Color } else { Write-Host $Text }
}
function Write-Part {
    param([string]$Text, [string]$Color = 'Gray')
    if ($Text.Length -eq 0) { return }
    if ($script:useColor) { Write-Host $Text -NoNewline -ForegroundColor $Color }
    else { Write-Host $Text -NoNewline }
}
function Write-Close { Write-Host '' }

# A panel is: 2-character rail + vertical edge + 72-character body + vertical edge.
# Write-PanelLine pads its segments to exactly that 72-character body, so every row of
# every panel lines up regardless of colour, glyph set, or content length.
function Write-FrameTop {
    param([string]$Label = '', [string]$Trailing = '', [string]$Color = 'DarkMagenta')
    $script:panelOpen = $true
    Write-Part ('  ' + $script:g.TL) $Color
    if (-not $Label) {
        Write-Part ((New-Fill $script:g.H $script:inner) + $script:g.TR) $Color
        Write-Close
        return
    }
    Write-Part ($script:g.H + ' ' + $Label) $script:col.Brand
    $body = $script:g.H + ' ' + $Label
    if ($Trailing) {
        Write-Part ('  ' + $Trailing + ' ') $script:col.Muted
        $body += '  ' + $Trailing + ' '
    } else {
        Write-Part ' ' $Color
        $body += ' '
    }
    Write-Part ((New-Fill $script:g.H ($script:inner - $body.Length)) + $script:g.TR) $Color
    Write-Close
}
function Write-FrameBottom {
    param([string]$Color = 'DarkMagenta')
    Write-Ui ('  ' + $script:g.BL + (New-Fill $script:g.H $script:inner) + $script:g.BR) $Color
    $script:panelOpen = $false
}
function Write-PanelLine {
    param([object[]]$Segments = @(), [string]$Color = 'DarkMagenta', [int]$Row = -1)
    # Row >= 0 redraws that console line in place instead of advancing, which is how the
    # interactive selector moves its highlight without reprinting the panel.
    if ($Row -ge 0) {
        try { [Console]::SetCursorPosition(0, $Row) } catch { return }
    }
    $budget = $script:inner
    Write-Part ('  ' + $script:g.V) $Color
    foreach ($segment in $Segments) {
        if ($budget -le 0) { break }
        $text = [string]$segment.T
        if ($text.Length -gt $budget) {
            if ($budget -ge 3) { $text = $text.Substring(0, $budget - 2) + '..' }
            else { $text = $text.Substring(0, $budget) }
        }
        $budget -= $text.Length
        Write-Part $text ([string]$segment.C)
    }
    if ($budget -gt 0) { Write-Part (New-Fill ' ' $budget) $Color }
    Write-Part $script:g.V $Color
    if ($Row -lt 0) { Write-Close }
}
function Write-PanelRow {
    param([string]$Text, [string]$Color = 'Gray', [int]$Row = -1)
    Write-PanelLine -Segments @(@{ T = $Text; C = $Color }) -Row $Row
}
function Write-Rule {
    param([string]$Color = 'DarkGray')
    Write-Ui ('  ' + (New-Fill $script:g.H ($script:width - 2))) $Color
}

# ---------------------------------------------------------------------------------
# Dashboard blocks
# ---------------------------------------------------------------------------------
function Write-IdentityCard {
    param([string]$Title, [string]$Subtitle, [string]$Tag)
    Write-Ui ''
    Write-FrameTop
    # Row 1: wordmark, product name, and the harness version pushed to the right edge.
    $gap = $script:inner - (2 + $Title.Length + 3 + $Subtitle.Length + $Tag.Length + 1)
    if ($gap -lt 1) { $gap = 1 }
    Write-PanelLine -Segments @(
        @{ T = '  '; C = $script:col.Frame }
        @{ T = $Title; C = $script:col.Brand }
        @{ T = '   '; C = $script:col.Frame }
        @{ T = $Subtitle; C = $script:col.Strong }
        @{ T = (New-Fill ' ' $gap); C = $script:col.Frame }
        @{ T = $Tag; C = $script:col.Muted }
        @{ T = ' '; C = $script:col.Frame }
    )
    # Row 2: one line of architecture.
    Write-PanelLine -Segments @(
        @{ T = ' '; C = $script:col.Frame }
        @{ T = ('in-memory L1 + on-disk L2 ' + $script:g.MD + ' pure Java'); C = $script:col.Muted }
    )
    Write-FrameBottom
    Write-Ui ''
}

function Write-KeyValue {
    param([object[]]$Pairs, [int]$ColumnWidth = 23)
    Write-Part '  ' $script:col.Text
    for ($i = 0; $i -lt $Pairs.Count; $i++) {
        $pair = $Pairs[$i]
        $label = [string]$pair.K + ' '
        $value = [string]$pair.V
        $isLast = $i -eq $Pairs.Count - 1
        if ($isLast -and $Pairs.Count -eq 1 -and (2 + $label.Length + $value.Length) -gt $script:width) {
            # A lone long value (a report path) hangs on its own line rather than being
            # truncated, so it stays copy-pasteable out of the console.
            Write-Part $label $script:col.Muted
            Write-Close
            Write-Part ('    ' + $value) $script:col.Strong
            Write-Close
            return
        }
        Write-Part $label $script:col.Muted
        Write-Part $value $script:col.Strong
        if (-not $isLast) {
            $gap = $ColumnWidth - ($label.Length + $value.Length)
            if ($gap -lt 1) { $gap = 1 }
            Write-Part (New-Fill ' ' $gap) $script:col.Text
        }
    }
    Write-Close
}

function Write-Step {
    param(
        [ValidateSet('run', 'ok', 'fail')][string]$State,
        [int]$Index, [int]$Total, [string]$Title,
        [string]$Detail = '', [string]$Duration = ''
    )
    $glyph = $script:g.Check
    $color = $script:col.Ok
    if ($State -eq 'run') { $glyph = $script:g.Now; $color = $script:col.Brand }
    elseif ($State -eq 'fail') { $glyph = $script:g.Cross; $color = $script:col.Bad }

    $chip = '[{0}/{1}]' -f $Index, $Total
    $fixed = 2 + 1 + 2 + $chip.Length + 2 + 16 + 2
    $room = $script:width - $fixed - $Duration.Length
    if ($Detail.Length -gt $room) {
        if ($room -lt 4) { $Detail = '' } else { $Detail = $Detail.Substring(0, $room - 1) }
    }
    $gap = $script:width - $fixed - $Detail.Length - $Duration.Length
    if ($gap -lt 1) { $gap = 1 }

    Write-Part '  ' $script:col.Text
    Write-Part $glyph $color
    Write-Part '  ' $script:col.Text
    Write-Part $chip $script:col.Brand
    Write-Part '  ' $script:col.Text
    Write-Part $Title.PadRight(16) $script:col.Strong
    Write-Part '  ' $script:col.Text
    Write-Part $Detail $script:col.Muted
    Write-Part (New-Fill ' ' $gap) $script:col.Text
    Write-Part $Duration $color
    Write-Close
}

function Write-PathList {
    param([object[]]$Pairs)
    # Either every path fits inline, or all of them hang on their own line. Mixing the
    # two styles in one block is what makes a footer look accidental.
    $longest = 0
    foreach ($pair in $Pairs) {
        $length = 2 + ([string]$pair.K).Length + 1 + ([string]$pair.V).Length
        if ($length -gt $longest) { $longest = $length }
    }
    if ($longest -le $script:width) {
        foreach ($pair in $Pairs) { Write-KeyValue @(@{ K = $pair.K; V = $pair.V }) }
        return
    }
    foreach ($pair in $Pairs) {
        Write-Part ('  ' + [string]$pair.K) $script:col.Muted
        Write-Close
        Write-Part ('    ' + [string]$pair.V) $script:col.Strong
        Write-Close
    }
}
function Write-Note {
    param([string]$Text, [string]$Kind = 'muted')
    $color = $script:col.Muted
    $lead = '  '
    if ($Kind -eq 'warn') { $color = $script:col.Warn; $lead = '  ' + $script:g.Warning + ' ' }
    $chunks = @(Split-Text $Text ($script:width - $lead.Length))
    for ($i = 0; $i -lt $chunks.Count; $i++) {
        Write-Part $(if ($i -eq 0) { $lead } else { ' ' * $lead.Length }) $color
        Write-Part $chunks[$i] $color
        Write-Close
    }
}

# ---------------------------------------------------------------------------------
# Console capability: a real terminal in, a real terminal out. Everything interactive
# (live status line, mode selector) is gated on this, so redirected output, CI capture
# and non-console hosts only ever see the durable output.
# ---------------------------------------------------------------------------------
function Test-InteractiveConsole {
    if ($Host.Name -ne 'ConsoleHost') { return $false }
    try {
        if ([Console]::IsInputRedirected) { return $false }
        if ([Console]::IsOutputRedirected) { return $false }
    } catch { return $false }
    return $true
}

$script:live = (-not $NoProgress) -and (Test-InteractiveConsole)
$script:liveWidth = $script:width
try {
    $window = [Console]::WindowWidth - 3
    if ($window -ge 40 -and $window -lt $script:liveWidth) { $script:liveWidth = $window }
} catch { }
$script:liveDirty = $false
$script:panelOpen = $false

function Update-Live {
    param([object[]]$Segments)
    if (-not $script:live) { return }
    try {
        $budget = $script:liveWidth
        Write-Part ([string][char]13) $script:col.Text
        foreach ($segment in $Segments) {
            if ($budget -le 0) { break }
            $text = [string]$segment.T
            if ($text.Length -gt $budget) { $text = $text.Substring(0, $budget) }
            $budget -= $text.Length
            Write-Part $text ([string]$segment.C)
        }
        if ($budget -gt 0) { Write-Part (New-Fill ' ' $budget) $script:col.Text }
        $script:liveDirty = $true
    } catch { $script:live = $false }
}
function Clear-Live {
    # Erases the line only. Live rendering stays enabled for the next step: this used to
    # switch it off, which is why the measure step lost its progress bar.
    if (-not $script:liveDirty) { return }
    try {
        Write-Part ([string][char]13 + (New-Fill ' ' ($script:liveWidth + 1)) + [string][char]13) $script:col.Text
    } catch { }
    $script:liveDirty = $false
}

# ---------------------------------------------------------------------------------
# Interactive measurement-mode selection
#
# Two presentations of the same question: an arrow-key picker when the console can be
# addressed reliably, and a numbered prompt otherwise. [Console]::CursorTop relies on the
# terminal answering a position query; terminals, SSH sessions and multiplexers that do
# not answer make it report 0, so the picker is only used when a probe proves it works.
# ---------------------------------------------------------------------------------
function Test-CursorAddressing {
    param([int]$ExpectedMinimum = 4)
    try {
        $row = [Console]::CursorTop
        if ($row -lt $ExpectedMinimum) { return $false }
        [Console]::SetCursorPosition(0, $row)
        return ([Console]::CursorTop -eq $row)
    } catch { return $false }
}

function Write-ModeChoice {
    param([hashtable]$Option, [bool]$IsSelected, [bool]$IsConfirmed, [int]$Row = -1)
    $marker = ' '
    $markerColor = $script:col.Muted
    if ($IsConfirmed) { $marker = $script:g.Check; $markerColor = $script:col.Ok }
    elseif ($IsSelected) { $marker = $script:g.Selected; $markerColor = $script:col.Brand }
    $labelColor = if ($IsSelected -or $IsConfirmed) { $script:col.Strong } else { $script:col.Text }
    Write-PanelLine -Row $Row -Segments @(
        @{ T = ' ' + $marker + '  '; C = $markerColor }
        @{ T = ([string]$Option.Label).PadRight(13) + ' '; C = $labelColor }
        @{ T = [string]$Option.Hint; C = $script:col.Muted }
    )
}

function Get-ModeOptions {
    # Hint strings are sized to the panel, so both presentations fit without wrapping.
    return @(
        @{ Value = 'thrpt'; Label = 'Throughput'; Hint = 'ops/s ' + $script:g.MD + ' operations completed per second' }
        @{ Value = 'sample'; Label = 'Sampled'; Hint = 'ns/op ' + $script:g.MD + ' latency percentiles p50 p95 p99' }
    )
}

function Show-ModePicker {
    param([object[]]$Options, [int]$Selected)
    Write-FrameTop -Label 'MEASUREMENT MODE'
    $bodyTop = [Console]::CursorTop
    Write-PanelRow ' How should the workloads be measured?'
    Write-PanelRow ''
    Write-ModeChoice -Option $Options[0] -IsSelected ($Selected -eq 0) -IsConfirmed $false
    Write-ModeChoice -Option $Options[1] -IsSelected ($Selected -eq 1) -IsConfirmed $false
    Write-PanelRow ''
    $arrows = if ($script:unicode) { $script:g.UpArrow + ' ' + $script:g.DownArrow } else { $script:g.UpArrow + '/' + $script:g.DownArrow }
    Write-PanelRow (' ' + $arrows + '  move    ENTER  confirm    t / s  shortcut')

    $done = $false
    while (-not $done) {
        $key = [Console]::ReadKey($true)
        $moved = $false
        switch ($key.Key) {
            'UpArrow' { if ($Selected -ne 0) { $Selected = 0; $moved = $true } }
            'DownArrow' { if ($Selected -ne 1) { $Selected = 1; $moved = $true } }
            'Enter' { $done = $true }
            default {
                $pressed = [string]$key.KeyChar
                if ($pressed -in @('t', 'T', '1')) { $Selected = 0; $done = $true }
                elseif ($pressed -in @('s', 'S', '2')) { $Selected = 1; $done = $true }
            }
        }
        if ($moved) {
            Write-ModeChoice -Row ($bodyTop + 2) -Option $Options[0] -IsSelected ($Selected -eq 0) -IsConfirmed $false
            Write-ModeChoice -Row ($bodyTop + 3) -Option $Options[1] -IsSelected ($Selected -eq 1) -IsConfirmed $false
        }
    }

    # Settle the panel in place: confirmed choice on top, one quiet hint underneath.
    Write-PanelRow '' -Row $bodyTop
    Write-ModeChoice -Row ($bodyTop + 1) -Option $Options[$Selected] -IsSelected $false -IsConfirmed $true
    Write-PanelRow '' -Row ($bodyTop + 2)
    Write-PanelRow (' change any time with -Mode ' + $Options[0].Value + ' or -Mode ' + $Options[1].Value) `
        -Row ($bodyTop + 3) -Color $script:col.Muted
    Write-PanelRow '' -Row ($bodyTop + 4)
    # Pull the closing edge up one row so the settled panel has no dead space, then wipe
    # the row the taller prompt used to occupy.
    [Console]::SetCursorPosition(0, $bodyTop + 5)
    Write-FrameBottom
    [Console]::SetCursorPosition(0, $bodyTop + 6)
    Write-Part (New-Fill ' ' ($script:width + 2)) $script:col.Text
    [Console]::SetCursorPosition(0, $bodyTop + 6)
    Write-Ui ''
    return $Selected
}

function Read-ModeChoice {
    param([object[]]$Options, [int]$Selected)
    Write-FrameTop -Label 'MEASUREMENT MODE'
    Write-PanelRow ' How should the workloads be measured?'
    Write-PanelRow ''
    for ($i = 0; $i -lt $Options.Count; $i++) {
        Write-PanelLine -Segments @(
            @{ T = ' ' + ($i + 1) + '  '; C = $script:col.Brand }
            @{ T = ([string]$Options[$i].Label).PadRight(13) + ' '; C = $script:col.Text }
            @{ T = [string]$Options[$i].Hint; C = $script:col.Muted }
        )
    }
    Write-FrameBottom
    while ($true) {
        $answer = Read-Host ('  Select 1 or 2, ENTER for ' + $Options[$Selected].Label)
        if ($null -eq $answer) { break }
        $answer = ([string]$answer).Trim()
        if ($answer -eq '' -or $answer -eq '1' -or $answer -in @('t', 'T')) { $Selected = 0; break }
        if ($answer -eq '2' -or $answer -in @('s', 'S')) { $Selected = 1; break }
        Write-Note -Text 'Enter 1 or 2, or press ENTER to keep the default.'
    }
    $chosen = $Options[$Selected]
    Write-Ui ''
    Write-Part ('  ' + $script:g.Check + '  ') $script:col.Ok
    Write-Part ([string]$chosen.Label) $script:col.Strong
    Write-Part ('  ' + [string]$chosen.Hint) $script:col.Muted
    Write-Close
    Write-Ui ''
    return $Selected
}

function Select-BenchmarkMode {
    param([string]$Default = 'thrpt')
    $options = Get-ModeOptions
    $selected = 0
    if ($Default -eq 'sample') { $selected = 1 }
    $chosen = $null
    if (Test-CursorAddressing) {
        try { $chosen = Show-ModePicker -Options $options -Selected $selected }
        catch { $chosen = $null; Write-Ui '' }
    }
    if ($null -eq $chosen) {
        $chosen = Read-ModeChoice -Options $options -Selected $selected
    }
    return [string]$options[$chosen].Value
}

# ---------------------------------------------------------------------------------
# Interactive benchmark concurrency selection
# ---------------------------------------------------------------------------------
function Get-BenchmarkTypeOptions {
    return @(
        @{ Value = 1; Label = 'Single threaded'; Hint = '1 worker thread for every workload' }
        @{ Value = 8; Label = 'Multi Threaded'; Hint = '8 worker threads for every workload' }
    )
}

function Write-BenchmarkTypeChoice {
    param([hashtable]$Option, [bool]$IsSelected, [bool]$IsConfirmed, [int]$Row = -1)
    $marker = ' '
    $markerColor = $script:col.Muted
    if ($IsConfirmed) { $marker = $script:g.Check; $markerColor = $script:col.Ok }
    elseif ($IsSelected) { $marker = $script:g.Selected; $markerColor = $script:col.Brand }
    $labelColor = if ($IsSelected -or $IsConfirmed) { $script:col.Strong } else { $script:col.Text }
    Write-PanelLine -Row $Row -Segments @(
        @{ T = ' ' + $marker + '  '; C = $markerColor }
        @{ T = ([string]$Option.Label).PadRight(18) + ' '; C = $labelColor }
        @{ T = [string]$Option.Hint; C = $script:col.Muted }
    )
}

function Show-BenchmarkTypePicker {
    param([object[]]$Options, [int]$Selected)
    Write-FrameTop -Label 'SELECT BENCHMARK TYPE'
    $bodyTop = [Console]::CursorTop
    Write-PanelRow ' Choose how many JMH worker threads to use.'
    Write-PanelRow ''
    Write-BenchmarkTypeChoice -Option $Options[0] -IsSelected ($Selected -eq 0) -IsConfirmed $false
    Write-BenchmarkTypeChoice -Option $Options[1] -IsSelected ($Selected -eq 1) -IsConfirmed $false
    Write-PanelRow ''
    $arrows = if ($script:unicode) { $script:g.UpArrow + ' ' + $script:g.DownArrow } else { $script:g.UpArrow + '/' + $script:g.DownArrow }
    Write-PanelRow (' ' + $arrows + '  move    ENTER  confirm    1 / 2  shortcut')

    $done = $false
    while (-not $done) {
        $key = [Console]::ReadKey($true)
        $moved = $false
        switch ($key.Key) {
            'UpArrow' { if ($Selected -ne 0) { $Selected = 0; $moved = $true } }
            'DownArrow' { if ($Selected -ne 1) { $Selected = 1; $moved = $true } }
            'Enter' { $done = $true }
            default {
                $pressed = [string]$key.KeyChar
                if ($pressed -in @('1', 's', 'S')) { $Selected = 0; $done = $true }
                elseif ($pressed -in @('2', 'm', 'M')) { $Selected = 1; $done = $true }
            }
        }
        if ($moved) {
            Write-BenchmarkTypeChoice -Row ($bodyTop + 2) -Option $Options[0] -IsSelected ($Selected -eq 0) -IsConfirmed $false
            Write-BenchmarkTypeChoice -Row ($bodyTop + 3) -Option $Options[1] -IsSelected ($Selected -eq 1) -IsConfirmed $false
        }
    }

    Write-PanelRow '' -Row $bodyTop
    Write-BenchmarkTypeChoice -Row ($bodyTop + 1) -Option $Options[$Selected] -IsSelected $false -IsConfirmed $true
    Write-PanelRow '' -Row ($bodyTop + 2)
    Write-PanelRow ' change any time with -Threads 1 or -Threads 8' -Row ($bodyTop + 3) -Color $script:col.Muted
    Write-PanelRow '' -Row ($bodyTop + 4)
    [Console]::SetCursorPosition(0, $bodyTop + 5)
    Write-FrameBottom
    [Console]::SetCursorPosition(0, $bodyTop + 6)
    Write-Part (New-Fill ' ' ($script:width + 2)) $script:col.Text
    [Console]::SetCursorPosition(0, $bodyTop + 6)
    Write-Ui ''
    return $Selected
}

function Read-BenchmarkTypeChoice {
    param([object[]]$Options, [int]$Selected)
    Write-FrameTop -Label 'SELECT BENCHMARK TYPE'
    Write-PanelRow ' Choose how many JMH worker threads to use.'
    Write-PanelRow ''
    for ($i = 0; $i -lt $Options.Count; $i++) {
        Write-PanelLine -Segments @(
            @{ T = ' ' + ($i + 1) + '  '; C = $script:col.Brand }
            @{ T = ([string]$Options[$i].Label).PadRight(18) + ' '; C = $script:col.Text }
            @{ T = [string]$Options[$i].Hint; C = $script:col.Muted }
        )
    }
    Write-FrameBottom
    while ($true) {
        $answer = Read-Host ('  Select 1 or 2, ENTER for ' + $Options[$Selected].Label)
        if ($null -eq $answer) { break }
        $answer = ([string]$answer).Trim()
        if ($answer -eq '' -or $answer -eq '1' -or $answer -in @('s', 'S')) { $Selected = 0; break }
        if ($answer -eq '2' -or $answer -in @('m', 'M')) { $Selected = 1; break }
        Write-Note -Text 'Enter 1 or 2, or press ENTER to keep the default.'
    }
    $chosen = $Options[$Selected]
    Write-Ui ''
    Write-Part ('  ' + $script:g.Check + '  ') $script:col.Ok
    Write-Part ([string]$chosen.Label) $script:col.Strong
    Write-Part ('  ' + [string]$chosen.Hint) $script:col.Muted
    Write-Close
    Write-Ui ''
    return $Selected
}

function Select-BenchmarkType {
    $options = Get-BenchmarkTypeOptions
    $selected = 0
    $chosen = $null
    if (Test-CursorAddressing) {
        try { $chosen = Show-BenchmarkTypePicker -Options $options -Selected $selected }
        catch { $chosen = $null; Write-Ui '' }
    }
    if ($null -eq $chosen) {
        $chosen = Read-BenchmarkTypeChoice -Options $options -Selected $selected
    }
    return [int]$options[$chosen].Value
}

# ---------------------------------------------------------------------------------
# Formatting helpers
# ---------------------------------------------------------------------------------
function Format-Elapsed {
    param([TimeSpan]$Elapsed)
    return ('{0:00}:{1:00}:{2:00}' -f [int][Math]::Floor($Elapsed.TotalHours), $Elapsed.Minutes, $Elapsed.Seconds)
}
# Display names for the harness methods. Anything not listed still works: unknown
# methods fall back to a spaced-out version of their own name.
$script:workloadNames = @{
    memoryRead = 'Memory read'
    diskRead   = 'Disk read'
    mix        = 'Mix 75R/25W'
    diskWrite  = 'Disk write'
}
$script:workloadOrder = @{
    'Memory read' = 0
    'Disk read'   = 1
    'Mix 75R/25W' = 2
    'Disk write'  = 3
}
function Format-WorkloadName {
    param([string]$Method)
    if ($script:workloadNames.ContainsKey($Method)) { return $script:workloadNames[$Method] }
    return [regex]::Replace($Method, '([a-z0-9])([A-Z])', '$1 $2')
}
function Format-Count {
    param([double]$Value)
    if ($Value -ge 100) { return $Value.ToString('N0', $culture) }
    if ($Value -ge 1) { return $Value.ToString('N2', $culture) }
    if ($Value -ge 0.001 -or $Value -eq 0) { return $Value.ToString('N3', $culture) }
    # Anything smaller would render as 0.000 and lose the measurement entirely.
    return $Value.ToString('0.##e+0', $culture)
}
function Format-Quantity {
    param([double]$Value, [string]$Unit, [int]$Width = 17)
    # "5,847,231 ops/s" and "0.171 us/op" carry their own unit. Only values that cannot
    # fit fall back to a compact form, so the column never overflows.
    $text = (Format-Count $Value) + ' ' + $Unit
    if ($text.Length -le $Width) { return $text }
    foreach ($step in @(@{ S = 'G'; F = 1000000000.0 }, @{ S = 'M'; F = 1000000.0 }, @{ S = 'k'; F = 1000.0 })) {
        if ($Value -ge $step.F) {
            $compact = ('{0:N2}{1} {2}' -f ($Value / $step.F), $step.S, $Unit)
            if ($compact.Length -le $Width) { return $compact }
        }
    }
    return $text
}
function Format-Bar {
    param([double]$Units, [int]$Width)
    # A single-workload run has no spread, so callers can legitimately hand in anything.
    if ([double]::IsNaN($Units) -or [double]::IsInfinity($Units)) { $Units = $Width }
    if ($Units -gt $Width) { $Units = $Width }
    if ($Units -lt 0) { $Units = 0 }
    $whole = [int][Math]::Floor($Units)
    $frac = $Units - $whole
    $text = New-Fill $script:g.Full $whole
    $used = $whole
    if ($frac -ge 0.5 -and $used -lt $Width) { $text += $script:g.Half; $used++ }
    return $text + (New-Fill $script:g.Empty ($Width - $used))
}
function Split-Text {
    param([string]$Text, [int]$MaxWidth)
    # Greedy word wrap; a single over-long token is hard-split so nothing ever wraps
    # by accident and breaks the dashboard's alignment.
    if ($MaxWidth -lt 8) { $MaxWidth = 8 }
    $lines = @()
    $current = ''
    foreach ($word in ($Text -split ' ')) {
        if ($word.Length -gt $MaxWidth) {
            if ($current) { $lines += $current; $current = '' }
            while ($word.Length -gt $MaxWidth) {
                $lines += $word.Substring(0, $MaxWidth)
                $word = $word.Substring($MaxWidth)
            }
            $current = $word
            continue
        }
        if (-not $current) { $current = $word }
        elseif (($current.Length + 1 + $word.Length) -le $MaxWidth) { $current += ' ' + $word }
        else { $lines += $current; $current = $word }
    }
    if ($current) { $lines += $current }
    return $lines
}
function Format-Path {
    param([string]$Path)
    # Short, copy-pasteable paths: anything below the project root loses the prefix.
    if (-not $Path) { return '' }
    if ($PSScriptRoot -and $Path.StartsWith($PSScriptRoot, [StringComparison]::OrdinalIgnoreCase)) {
        $relative = $Path.Substring($PSScriptRoot.Length)
        $relative = $relative.TrimStart([IO.Path]::DirectorySeparatorChar, [IO.Path]::AltDirectorySeparatorChar)
        if ($relative) { return $relative }
    }
    return $Path
}
function Format-Mode {
    param([string]$Name)
    switch ($Name) {
        'thrpt' { return 'throughput' }
        'avgt' { return 'average time' }
        'sample' { return 'sampling' }
        'ss' { return 'single shot' }
    }
    return $Name
}

function ConvertTo-NativeArgument {
    param([AllowEmptyString()][string]$Value)
    # Windows CRT quoting; also supported by ProcessStartInfo on Unix.
    if ($Value.Length -gt 0 -and $Value -notmatch '[\s"]') { return $Value }
    $escaped = [regex]::Replace($Value, '(\\*)"', '$1$1\"')
    $escaped = [regex]::Replace($escaped, '(\\+)$', '$1$1')
    return '"' + $escaped + '"'
}

# ---------------------------------------------------------------------------------
# JMH status parsing: drives the live line only. Full JMH output goes to the log.
# ---------------------------------------------------------------------------------
function Update-JmhStatus {
    param([string]$Line, [hashtable]$Status)
    if ($Line -match '^# Run progress:\s+([\d.]+)% complete(?:,\s*ETA (.*))?') {
        $Status.Percent = [Math]::Min(99.0, [double]::Parse($Matches[1], $culture))
        if ($Matches[2]) { $Status.Eta = $Matches[2].TrimEnd('.') }
    } elseif ($Line -match '^# Benchmark:\s+(\S+)') {
        $name = ($Matches[1] -split '\.')[-1]
        $Status.Workload = $name
        $Status.Seen[$name] = $true
    } elseif ($Line -match '^# Fork:\s+(\d+ of \d+)') {
        $Status.Fork = $Matches[1]
    } elseif ($Line -match '^# Warmup Iteration\s+(\d+)') {
        $Status.Detail = 'warmup ' + $Matches[1]
    } elseif ($Line -match '^Iteration\s+(\d+)') {
        $Status.Detail = 'iteration ' + $Matches[1]
    }
}

# ---------------------------------------------------------------------------------
# Child process runner: quiet, async, logged to disk, never streaming into the UI.
# ---------------------------------------------------------------------------------
function New-LiveSegments {
    param(
        [switch]$Jmh, [int]$StepIndex, [int]$StepTotal, [string]$StepTitle,
        [hashtable]$State, [string]$Elapsed, [int]$Frame, [int]$BarWidth = 22
    )
    $chip = '[{0}/{1}]' -f $StepIndex, $StepTotal
    # The leading glyph is the spinner: motion here is the only thing that proves the
    # line is alive while JMH is between progress reports, and it costs no extra width.
    $spin = $script:g.Spin[$Frame % $script:g.Spin.Count]
    $head = @(
        @{ T = '  '; C = $script:col.Text }
        @{ T = $spin; C = $script:col.Brand }
        @{ T = '  ' + $chip + '  '; C = $script:col.Brand }
    )
    $segments = @()
    foreach ($segment in $head) { $segments += $segment }
    if ($Jmh) {
        # The step chip plus the workload name identify the line, so the bar, the
        # percentage, and one meta field are all that need to fit beside them.
        $filled = [int][Math]::Round($BarWidth * $State.Percent / 100.0)
        $bar = (New-Fill $script:g.Full $filled) + (New-Fill $script:g.Empty ($BarWidth - $filled))
        $segments += @{ T = '['; C = $script:col.Muted }
        $segments += @{ T = $bar; C = $script:col.Brand }
        $segments += @{ T = ']  ' + ('{0,3}%' -f [int]$State.Percent) + '  '; C = $script:col.Strong }
        $segments += @{ T = (Format-WorkloadName $State.Workload); C = $script:col.Strong }
        $meta = $State.Detail
        if ($State.Eta) { $meta = 'ETA ' + $State.Eta }
        elseif ($State.Fork) { $meta = 'fork ' + $State.Fork }
        $segments += @{ T = '  ' + $script:g.MD + ' ' + $meta; C = $script:col.Muted }
    } else {
        # Build phase: Gradle reports nothing machine-readable, so the line shows the
        # step, a fixed caption, and elapsed time beside the leading spinner.
        $segments += @{ T = $StepTitle.PadRight(14); C = $script:col.Strong }
        $segments += @{ T = '  resolving dependencies'; C = $script:col.Muted }
        $segments += @{ T = '    ' + $Elapsed; C = $script:col.Muted }
    }
    return $segments
}
function Invoke-QuietProcess {
    param(
        [string]$FilePath,
        [string[]]$Arguments,
        [string]$LogPath,
        [int]$StepIndex, [int]$StepTotal, [string]$StepTitle,
        [string]$Activity,
        [switch]$Jmh
    )
    $script:activeLog = $LogPath
    $info = New-Object Diagnostics.ProcessStartInfo
    $info.FileName = $FilePath
    $argumentText = (@($Arguments | ForEach-Object { ConvertTo-NativeArgument $_ }) -join ' ')
    if ($script:onWindows -and [IO.Path]::GetExtension($FilePath) -eq '.bat') {
        # cmd /s /c needs an outer quote pair around the entire command.
        $info.FileName = $env:ComSpec
        $info.Arguments = '/d /s /c ""' + $FilePath + '" ' + $argumentText + '"'
    } else { $info.Arguments = $argumentText }
    $info.WorkingDirectory = $PSScriptRoot
    $info.UseShellExecute = $false
    $info.CreateNoWindow = $true
    $info.RedirectStandardOutput = $true
    $info.RedirectStandardError = $true
    $process = New-Object Diagnostics.Process
    $process.StartInfo = $info
    $writer = New-Object IO.StreamWriter($LogPath, $false, (New-Object Text.UTF8Encoding($false)))
    $writer.AutoFlush = $true
    $timer = [Diagnostics.Stopwatch]::StartNew()
    $state = @{
        Percent = 0.0; Workload = 'starting'; Detail = 'preparing JVM'; Eta = ''
        Fork = ''; Seen = @{}
    }
    $frame = 0
    $barWidth = 20
    try {
        $null = $process.Start()
        # Both pipes are read asynchronously. No event callbacks, jobs, UI output, or
        # progress counters ever run inside the benchmark JVM or its timed methods.
        $outTask = $process.StandardOutput.ReadLineAsync()
        $errTask = $process.StandardError.ReadLineAsync()
        while ($null -ne $outTask -or $null -ne $errTask -or -not $process.HasExited) {
            # Cap each pass so a busy child cannot starve stderr or UI refreshes.
            for ($n = 0; $n -lt 200 -and $null -ne $outTask -and $outTask.IsCompleted; $n++) {
                $line = $outTask.GetAwaiter().GetResult()
                if ($null -eq $line) { $outTask = $null } else {
                    $writer.WriteLine($line)
                    if ($Jmh) { Update-JmhStatus $line $state }
                    $outTask = $process.StandardOutput.ReadLineAsync()
                }
            }
            for ($n = 0; $n -lt 200 -and $null -ne $errTask -and $errTask.IsCompleted; $n++) {
                $line = $errTask.GetAwaiter().GetResult()
                if ($null -eq $line) { $errTask = $null } else {
                    $writer.WriteLine('[stderr] ' + $line)
                    $errTask = $process.StandardError.ReadLineAsync()
                }
            }
            if ($script:live) {
                Update-Live (New-LiveSegments -Jmh:$Jmh -StepIndex $StepIndex -StepTotal $StepTotal `
                        -StepTitle $StepTitle -State $state -Elapsed (Format-Elapsed $timer.Elapsed) `
                        -Frame $frame -BarWidth $barWidth)
                $frame++
            }
            if (-not $process.HasExited -or $null -ne $outTask -or $null -ne $errTask) {
                Start-Sleep -Milliseconds 150
            }
        }
        $process.WaitForExit()
        if ($process.ExitCode -ne 0) {
            $script:lastFailureLog = $LogPath
            throw "$Activity failed (exit $($process.ExitCode))."
        }
    } finally {
        Clear-Live
        # Best-effort cleanup on interruption, including Windows child JVMs.
        try {
            if (-not $process.HasExited) {
                if ($script:onWindows) {
                    $killer = New-Object Diagnostics.ProcessStartInfo
                    $killer.FileName = 'taskkill.exe'
                    $killer.Arguments = "/PID $($process.Id) /T /F"
                    $killer.UseShellExecute = $false
                    $killer.CreateNoWindow = $true
                    $killer.RedirectStandardOutput = $true
                    $killer.RedirectStandardError = $true
                    $killProcess = [Diagnostics.Process]::Start($killer)
                    $killProcess.WaitForExit(5000) | Out-Null
                    $killProcess.Dispose()
                } elseif ($PSVersionTable.PSVersion.Major -ge 7) { $process.Kill($true) }
                else { $process.Kill() }
            }
        } catch { }
        $writer.Dispose()
        $process.Dispose()
    }
    return $timer.Elapsed
}

# Pull the most useful line out of a failed log so the screen is actionable and the
# reader is not forced to open the file just to learn what broke.
function Get-FailureHint {
    param([string]$LogPath)
    if (-not $LogPath) { return '' }
    if (-not (Test-Path -LiteralPath $LogPath -PathType Leaf)) { return '' }
    try {
        $noise = '^(#|$|\s*[>+]|Starting a Gradle Daemon|Downloading|REMEMBER:|[0-9]+% )'
        $lines = @(Get-Content -LiteralPath $LogPath -Tail 60 |
            ForEach-Object { ($_ -replace '^\[stderr\]\s*', '').Trim() } |
            Where-Object { $_ -and $_ -notmatch $noise })
        if ($lines.Count -eq 0) { return '' }
        $hint = $lines[$lines.Count - 1]
        # Prefer a line that actually names the problem over whatever printed last.
        $errorish = @($lines | Where-Object { $_ -match '(?i)error|exception|caused by|failed|miss-spelled|no matching|invalid' })
        if ($errorish.Count -gt 0) { $hint = $errorish[0] }
        if ($hint.Length -gt 140) { $hint = $hint.Substring(0, 137) + '...' }
        return $hint
    } catch { return '' }
}

# ---------------------------------------------------------------------------------
# Results
# ---------------------------------------------------------------------------------
function Read-JmhResults {
    param([string]$JsonPath)
    # PS 5.1 emits a JSON root array as ONE pipeline object, whereas PS 7 enumerates
    # it. Assign first, then enumerate explicitly.
    $parsed = Get-Content -LiteralPath $JsonPath -Raw | ConvertFrom-Json
    foreach ($row in $parsed) {
        if ($null -eq $row) { continue }
        if ($row.primaryMetric.score -is [array]) {
            throw "Expected one numeric score per JMH row. Check the report: $JsonPath"
        }
        Write-Output $row
    }
}

function Get-OptionalPropertyValue {
    param([object]$Object, [string]$Name)
    if ($null -eq $Object) { return $null }
    $property = $Object.PSObject.Properties[$Name]
    if ($null -eq $property) { return $null }
    return $property.Value
}

function ConvertTo-OptionalDouble {
    param([object]$Value)
    if ($null -eq $Value) { return $null }
    try { $parsed = [Convert]::ToDouble($Value, $culture) }
    catch { return $null }
    if ([double]::IsNaN($parsed) -or [double]::IsInfinity($parsed)) { return $null }
    return $parsed
}

function Get-OptionalMetricScore {
    param([object]$Metrics, [string]$Name)
    $metric = Get-OptionalPropertyValue -Object $Metrics -Name $Name
    if ($null -eq $metric) { return $null }
    return (ConvertTo-OptionalDouble -Value (Get-OptionalPropertyValue -Object $metric -Name 'score'))
}

function Get-OptionalMetricUnit {
    param([object]$Metrics, [string]$Name)
    $metric = Get-OptionalPropertyValue -Object $Metrics -Name $Name
    if ($null -eq $metric) { return '' }
    $unitValue = Get-OptionalPropertyValue -Object $metric -Name 'scoreUnit'
    if ($null -eq $unitValue) { return '' }
    return [string]$unitValue
}

function ConvertTo-CsvNumber {
    param([object]$Value)
    if ($null -eq $Value) { return '' }
    return ([double]$Value).ToString('R', $culture)
}

function Get-ResultModels {
    param([string]$JsonPath)
    $rows = @(Read-JmhResults -JsonPath $JsonPath)
    if ($rows.Count -eq 0) { throw 'JMH produced no results. Check the benchmark filter.' }
    $models = @()
    foreach ($row in $rows) {
        $metric = $row.primaryMetric
        $score = [double]$metric.score
        $error = 0.0
        $errorKnown = $false
        if ([double]::TryParse([string]$metric.scoreError, [Globalization.NumberStyles]::Float, $culture, [ref]$error)) {
            if (-not [double]::IsNaN($error) -and -not [double]::IsInfinity($error) -and $score -gt 0) {
                $errorKnown = $true
            }
        }
        $p50 = $null; $p95 = $null; $p99 = $null
        if ($Mode -eq 'sample') {
            $p = Get-OptionalPropertyValue -Object $metric -Name 'scorePercentiles'
            $p50 = ConvertTo-OptionalDouble -Value (Get-OptionalPropertyValue -Object $p -Name '50.0')
            $p95 = ConvertTo-OptionalDouble -Value (Get-OptionalPropertyValue -Object $p -Name '95.0')
            $p99 = ConvertTo-OptionalDouble -Value (Get-OptionalPropertyValue -Object $p -Name '99.0')
        }

        $gcAllocRateNorm = $null; $gcCount = $null
        $gcAllocRateNormUnit = ''; $gcCountUnit = ''
        if ($Gc) {
            $secondary = Get-OptionalPropertyValue -Object $row -Name 'secondaryMetrics'
            $gcAllocRateNorm = Get-OptionalMetricScore -Metrics $secondary -Name 'gc.alloc.rate.norm'
            $gcCount = Get-OptionalMetricScore -Metrics $secondary -Name 'gc.count'
            $gcAllocRateNormUnit = Get-OptionalMetricUnit -Metrics $secondary -Name 'gc.alloc.rate.norm'
            $gcCountUnit = Get-OptionalMetricUnit -Metrics $secondary -Name 'gc.count'
        }

        $models += [pscustomobject]@{
            Name = (Format-WorkloadName ($row.benchmark -split '\.')[-1])
            Raw = $score
            Relative = if ($errorKnown) { ($error / $score) * 100.0 } else { $null }
            Unit = [string]$metric.scoreUnit
            P50 = $p50; P95 = $p95; P99 = $p99
            GcAllocRateNorm = $gcAllocRateNorm
            GcAllocRateNormUnit = $gcAllocRateNormUnit
            GcCount = $gcCount
            GcCountUnit = $gcCountUnit
        }
    }
    return @($models | Sort-Object {
        if ($script:workloadOrder.ContainsKey($_.Name)) { $script:workloadOrder[$_.Name] } else { 99 }
    })
}

function Show-Results {
    param([string]$JsonPath)
    $models = @(Get-ResultModels -JsonPath $JsonPath)
    $higherIsBetter = $Mode -eq 'thrpt'

    # One unit serves the whole table, chosen from the largest raw value, so time-based
    # modes can never mix "171 ns/op" and "83.70 us/op" rows in the same column.
    $levels = @($models | ForEach-Object { $_.Raw })
    $largest = ($levels | Measure-Object -Maximum).Maximum
    $smallest = ($levels | Measure-Object -Minimum).Minimum
    $scale = 1.0
    $unit = $models[0].Unit
    if ($unit -eq 's/op') {
        if ($largest -lt 0.000001) { $scale = 1000000000.0; $unit = 'ns/op' }
        elseif ($largest -lt 0.001) { $scale = 1000000.0; $unit = 'us/op' }
        elseif ($largest -lt 1) { $scale = 1000.0; $unit = 'ms/op' }
    } elseif ($unit -eq 'ops/s') { $unit = 'ops/sec' }

    # The leader sets the reference. Bars are log-normalised, so a 490x spread between
    # an L1 read and a fsync'd write stays readable on a 26-character axis.
    if ($higherIsBetter) {
        $best = $largest * $scale
        $worst = $smallest * $scale
    } else {
        $best = $smallest * $scale
        $worst = $largest * $scale
    }
    $spread = 1.0
    if ($worst -gt 0 -and $best -gt 0) {
        if ($higherIsBetter) { $spread = $best / $worst } else { $spread = $worst / $best }
    }
    $span = [Math]::Log10($spread)
    $barWidth = 26

    $valueHeading = if ($higherIsBetter) { 'THROUGHPUT' } else { 'LATENCY' }
    Write-Ui ''
    Write-FrameTop -Label 'RESULTS' -Trailing 'bars are log scale'
    $header = ' ' + 'WORKLOAD'.PadRight(18) + $valueHeading.PadLeft(14) + ' ' + 'CI'.PadLeft(9) + '  '
    Write-PanelRow $header $script:col.Muted
    foreach ($model in $models) {
        $score = $model.Raw * $scale
        $units = [double]$barWidth
        if ($span -gt 0 -and $score -gt 0) {
            $ratio = 1.0
            if ($higherIsBetter) { $ratio = $best / $score } else { $ratio = $score / $best }
            if ($ratio -lt 1) { $ratio = 1 }
            $units = $barWidth - [Math]::Round(($barWidth - 1) * ([Math]::Log10($ratio) / $span))
        }
        $bar = Format-Bar $units $barWidth

        $ci = '--'
        if ($null -ne $model.Relative) {
            $amount = $model.Relative
            # Short, noisy runs report enormous half-widths; step the precision down so
            # the column never grows past its nine characters.
            if ($amount -ge 9999.5) { $ci = '>9999%' }
            elseif ($amount -ge 100) { $ci = ('{0:N0}%' -f $amount) }
            elseif ($amount -ge 10) { $ci = ('{0:N1}%' -f $amount) }
            else { $ci = ('{0:N1}%' -f $amount) }
            if ($script:unicode) { $ci = [string][char]0x00B1 + $ci } else { $ci = '+/-' + $ci }
        }
        $name = $model.Name
        if ($name.Length -gt 18) { $name = $name.Substring(0, 17) + '.' }
        $scoreText = Format-Quantity -Value $score -Unit $unit -Width 14

        Write-PanelLine -Segments @(
            @{ T = ' '; C = $script:col.Frame }
            @{ T = $name.PadRight(18); C = $script:col.Strong }
            @{ T = $scoreText.PadLeft(14); C = $script:col.Strong }
            @{ T = ' '; C = $script:col.Frame }
            @{ T = $ci.PadLeft(9); C = $script:col.Muted }
            @{ T = '  '; C = $script:col.Frame }
            @{ T = $bar; C = $script:col.Brand }
            @{ T = ' '; C = $script:col.Frame }
        )

        if ($Mode -eq 'sample' -and ($null -ne $model.P50 -or $null -ne $model.P95 -or $null -ne $model.P99)) {
            $percentiles = @()
            if ($null -ne $model.P50) { $percentiles += ('p50 ' + (Format-Count ($model.P50 * $scale))) }
            if ($null -ne $model.P95) { $percentiles += ('p95 ' + (Format-Count ($model.P95 * $scale))) }
            if ($null -ne $model.P99) { $percentiles += ('p99 ' + (Format-Count ($model.P99 * $scale))) }
            Write-PanelRow ('  ' + ($percentiles -join ('  ' + $script:g.MD + '  ')) + ' ' + $unit) $script:col.Muted
        }

        if ($Gc) {
            $gcDetails = @()
            if ($null -ne $model.GcAllocRateNorm) {
                $allocUnit = if ($model.GcAllocRateNormUnit) { $model.GcAllocRateNormUnit } else { 'B/op' }
                $gcDetails += ('alloc ' + (Format-Count $model.GcAllocRateNorm) + ' ' + $allocUnit)
            }
            if ($null -ne $model.GcCount) {
                $countUnit = if ($model.GcCountUnit) { $model.GcCountUnit } else { 'counts' }
                $gcDetails += ('GC ' + (Format-Count $model.GcCount) + ' ' + $countUnit)
            }
            $gcText = if ($gcDetails.Count -gt 0) {
                '  GC  ' + ($gcDetails -join ('  ' + $script:g.MD + '  '))
            } else {
                '  GC metrics unavailable'
            }
            Write-PanelRow $gcText $script:col.Muted
        }
    }
    Write-FrameBottom

    $direction = if ($higherIsBetter) { 'higher is better' } else { 'lower is better' }
    Write-Ui ''
    Write-Part ('  ' + $script:g.Full + ' ') $script:col.Brand
    Write-Part ($direction + '    ') $script:col.Muted
    Write-Part ($script:g.Full + ' ') $script:col.Muted
    Write-Part 'CI is the 99.9% half-width' $script:col.Muted
    Write-Close
}

# ---- main -----------------------------------------------------------------------

Push-Location $PSScriptRoot
try {
    $javaName = if ($script:onWindows) { 'java.exe' } else { 'java' }
    $javacName = if ($script:onWindows) { 'javac.exe' } else { 'javac' }
    if ($JavaHome) {
        $JavaHome = (Resolve-Path -LiteralPath $JavaHome).ProviderPath
        $java = Join-Path $JavaHome "bin/$javaName"
    } else {
        $java = (Get-Command $javaName -CommandType Application -ErrorAction Stop).Source
        # Resolve symlinked Unix PATH entries where supported (e.g. /usr/bin/java).
        if (-not $script:onWindows -and $PSVersionTable.PSVersion.Major -ge 7) {
            $target = (Get-Item -LiteralPath $java).ResolveLinkTarget($true)
            if ($null -ne $target) { $java = $target.FullName }
        }
        $JavaHome = Split-Path (Split-Path $java -Parent) -Parent
    }
    if (-not (Test-Path -LiteralPath (Join-Path $JavaHome "bin/$javacName") -PathType Leaf)) {
        throw "A full JDK 21+ is required. Set JAVA_HOME or pass -JavaHome pointing to a JDK, not its bin directory. Selected: $JavaHome"
    }
    $null = Get-Command $java -CommandType Application -ErrorAction Stop
    $env:JAVA_HOME = $JavaHome
    $info = New-Object Diagnostics.ProcessStartInfo
    $info.FileName = $java
    $info.Arguments = '-version'
    $info.UseShellExecute = $false
    $info.RedirectStandardOutput = $true
    $info.RedirectStandardError = $true
    $process = New-Object Diagnostics.Process
    $process.StartInfo = $info
    try {
        $null = $process.Start()
        $stdoutTask = $process.StandardOutput.ReadToEndAsync()
        $stderrTask = $process.StandardError.ReadToEndAsync()
        $process.WaitForExit()
        $versionText = $stdoutTask.GetAwaiter().GetResult() + $stderrTask.GetAwaiter().GetResult()
        if ($process.ExitCode -ne 0) { throw "Java version check failed: $versionText" }
    } finally { $process.Dispose() }
    $versionMatch = [regex]::Match($versionText, 'version\s+"(?<version>(?<major>\d+)[^"]*)"')
    if (-not $versionMatch.Success -or [int]$versionMatch.Groups['major'].Value -lt 21) {
        throw 'Clorine requires JDK 21 or newer. Set JAVA_HOME or pass -JavaHome.'
    }
    $javaVersion = $versionMatch.Groups['version'].Value

    $threadsLabel = if ($Threads -eq 1) { '1 thread' } else { "$Threads threads" }
    $benchmarkTypeLabel = if ($Threads -eq 1) { 'Single threaded' } elseif ($Threads -eq 8) { 'Multi Threaded' } else { 'Custom' }
    $forksLabel = if ($Forks -eq 1) { '1 fork' } else { "$Forks forks" }
    $payloadLabel = '{0:N0} B' -f $PayloadBytes

    Write-IdentityCard -Title 'C L O R I N E' -Subtitle 'BENCHMARK STUDIO' -Tag 'JMH 1.37'

    # An explicit -Threads always wins. Interactive runs without it offer the two
    # supported presets; redirected/CI runs retain the one-thread default.
    if (-not $PSBoundParameters.ContainsKey('Threads') -and (Test-InteractiveConsole)) {
        $Threads = Select-BenchmarkType
        $threadsLabel = if ($Threads -eq 1) { '1 thread' } else { "$Threads threads" }
        $benchmarkTypeLabel = if ($Threads -eq 1) { 'Single threaded' } else { 'Multi Threaded' }
    }

    # An explicit -Mode always wins; otherwise the person at the console is asked.
    if (-not $PSBoundParameters.ContainsKey('Mode')) {
        if (Test-InteractiveConsole) {
            $Mode = Select-BenchmarkMode -Default 'thrpt'
        }
    }

    Write-KeyValue @(
        @{ K = 'Java'; V = $javaVersion }, @{ K = 'Gradle'; V = '9.6.0' }, @{ K = 'Threads'; V = $threadsLabel }
    )
    Write-KeyValue @(
        @{ K = 'Benchmark type'; V = $benchmarkTypeLabel }, @{ K = 'Forks'; V = $forksLabel }
    )
    Write-KeyValue @(
        @{ K = 'Mode'; V = (Format-Mode $Mode) }, @{ K = 'Payload'; V = $payloadLabel }, @{ K = 'GC profiler'; V = [string]$Gc }
    )
    $warmupLabel = if ($Warmup -eq 0) { 'no warmup' } else { "$Warmup warmup $($script:g.Times) $WarmupTime" }
    Write-KeyValue @(@{ K = 'Iterations'; V = "$warmupLabel  $($script:g.MD)  $Iterations measured $($script:g.Times) $MeasurementTime" })
    Write-KeyValue @(@{ K = 'Workloads'; V = $Include })
    Write-Ui ''

    if (-not [IO.Path]::IsPathRooted($ResultsDirectory)) { $ResultsDirectory = Join-Path $PSScriptRoot $ResultsDirectory }
    $null = New-Item -ItemType Directory -Path $ResultsDirectory -Force
    $stamp = (Get-Date -Format 'yyyyMMdd-HHmmss-fff') + '-' + [Guid]::NewGuid().ToString('N').Substring(0, 8)
    $base = Join-Path $ResultsDirectory "jmh-$stamp"
    $script:uiErrorLog = "$base-ui-error.log"
    $jsonPath = "$base.json"
    $result = "$base.$ResultFormat"
    $buildLog = "$base-build.log"
    $runLog = "$base.log"
    $wrapper = if ($script:onWindows) { 'gradlew.bat' } else { 'gradlew' }
    $totalSteps = 2

    $buildTimer = Invoke-QuietProcess -FilePath (Join-Path $PSScriptRoot $wrapper) `
        -Arguments @('--console=plain', '--stacktrace', 'jmhJar') -LogPath $buildLog `
        -StepIndex 1 -StepTotal $totalSteps -StepTitle 'Build harness' -Activity 'clorine / build'
    Write-Step -State ok -Index 1 -Total $totalSteps -Title 'Build harness' `
        -Detail 'compiled and packaged' -Duration (Format-Elapsed $buildTimer)

    # JSON is always the canonical result for the dashboard. CSV, when requested, is
    # exported from these same scores rather than running the benchmarks twice.
    $jmhArgs = @('-jar', (Join-Path $PSScriptRoot 'build/libs/clorine-benchmarks.jar'),
        $Include, '-wi', "$Warmup", '-i', "$Iterations", '-w', $WarmupTime,
        '-r', $MeasurementTime, '-t', "$Threads", '-f', "$Forks",
        '-p', "payloadBytes=$PayloadBytes", '-bm', $Mode,
        '-v', 'NORMAL', '-rf', 'json', '-rff', $jsonPath, '-foe', 'true')
    if ($Gc) { $jmhArgs += @('-prof', 'gc') }
    $runTimer = Invoke-QuietProcess -FilePath $java -Arguments $jmhArgs -LogPath $runLog `
        -StepIndex 2 -StepTotal $totalSteps -StepTitle 'Run workloads' -Activity 'clorine / measure' -Jmh

    if (-not (Test-Path -LiteralPath $jsonPath -PathType Leaf)) { throw 'JMH finished without producing its JSON report.' }
    $models = @(Get-ResultModels -JsonPath $jsonPath)
    $workloadsLabel = if ($models.Count -eq 1) { '1 workload measured' } else { "$($models.Count) workloads measured" }
    Write-Step -State ok -Index 2 -Total $totalSteps -Title 'Run workloads' `
        -Detail $workloadsLabel -Duration (Format-Elapsed $runTimer)

    if ($ResultFormat -eq 'csv') {
        # Export selected primary/secondary metrics directly from the JMH rows.
        # The raw JSON is retained alongside CSV for full per-fork and profiler detail.
        $rawRows = @(Read-JmhResults -JsonPath $jsonPath)
        $rawRows | ForEach-Object {
            $payload = ''
            if ($_.params -and $_.params.PSObject.Properties['payloadBytes']) {
                $payload = [string]$_.params.payloadBytes
            }
            $csvRow = [ordered]@{
                Benchmark = ($_.benchmark -split '\.')[-1]
                Mode = $_.mode
                Threads = $_.threads
                Forks = $_.forks
                MeasurementIterations = $_.measurementIterations
                Score = ([double]$_.primaryMetric.score).ToString('R', $culture)
                'Score Error (99.9%)' = [string]$_.primaryMetric.scoreError
                Unit = $_.primaryMetric.scoreUnit
                'Param: payloadBytes' = $payload
            }
            if ($Gc) {
                $secondary = Get-OptionalPropertyValue -Object $_ -Name 'secondaryMetrics'
                $gcAlloc = Get-OptionalMetricScore -Metrics $secondary -Name 'gc.alloc.rate.norm'
                $gcAllocRate = Get-OptionalMetricScore -Metrics $secondary -Name 'gc.alloc.rate'
                $gcCount = Get-OptionalMetricScore -Metrics $secondary -Name 'gc.count'
                $gcTime = Get-OptionalMetricScore -Metrics $secondary -Name 'gc.time'
                $csvRow['GC Allocation (B/op)'] = ConvertTo-CsvNumber -Value $gcAlloc
                $csvRow['GC Allocation Rate (MB/sec)'] = ConvertTo-CsvNumber -Value $gcAllocRate
                $csvRow['GC Count'] = ConvertTo-CsvNumber -Value $gcCount
                $csvRow['GC Time (ms)'] = ConvertTo-CsvNumber -Value $gcTime
            }
            if ($Mode -eq 'sample') {
                $percentiles = Get-OptionalPropertyValue -Object $_.primaryMetric -Name 'scorePercentiles'
                $percentileUnit = [string]$_.primaryMetric.scoreUnit
                $p50Value = ConvertTo-OptionalDouble -Value (Get-OptionalPropertyValue -Object $percentiles -Name '50.0')
                $p95Value = ConvertTo-OptionalDouble -Value (Get-OptionalPropertyValue -Object $percentiles -Name '95.0')
                $p99Value = ConvertTo-OptionalDouble -Value (Get-OptionalPropertyValue -Object $percentiles -Name '99.0')
                $p50Column = 'P50 ({0})' -f $percentileUnit
                $p95Column = 'P95 ({0})' -f $percentileUnit
                $p99Column = 'P99 ({0})' -f $percentileUnit
                $csvRow[$p50Column] = ConvertTo-CsvNumber -Value $p50Value
                $csvRow[$p95Column] = ConvertTo-CsvNumber -Value $p95Value
                $csvRow[$p99Column] = ConvertTo-CsvNumber -Value $p99Value
            }
            [pscustomobject]$csvRow
        } | Export-Csv -LiteralPath $result -NoTypeInformation -Encoding UTF8
    }

    Show-Results $jsonPath
    Write-Note -Kind warn -Text 'L2 reads may be served from the OS page cache; Disk write waits for each durability barrier, while Mix (75% read / 25% write) batches write flush barriers.'
    Write-Note -Kind warn -Text 'Short runs are smoke tests, not performance baselines.'
    Write-Ui ''
    Write-Rule
    Write-Part ('  ' + $script:g.Check + '  ') $script:col.Ok
    Write-Part 'complete in ' $script:col.Muted
    Write-Part (Format-Elapsed $clock.Elapsed) $script:col.Strong
    Write-Close
    $paths = @(@{ K = 'report'; V = (Format-Path $result) })
    if ($ResultFormat -eq 'csv') { $paths += @{ K = 'raw json'; V = (Format-Path $jsonPath) } }
    $paths += @{ K = 'build log'; V = (Format-Path $buildLog) }
    $paths += @{ K = 'run log'; V = (Format-Path $runLog) }
    Write-PathList $paths
    Write-Ui ''
} catch {
    $exitCode = 1
    Clear-Live
    if ($script:panelOpen) { Write-FrameBottom -Color $script:col.Bad }
    $message = $_.Exception.Message
    $hint = Get-FailureHint $script:lastFailureLog
    Write-Ui ''
    Write-FrameTop -Label 'RUN STOPPED' -Color $script:col.Bad
    Write-PanelLine -Segments @(
        @{ T = ' ' + $script:g.Cross + ' '; C = $script:col.Bad }
        @{ T = $message; C = $script:col.Warn }
    ) -Color $script:col.Bad
    if ($hint) {
        Write-PanelLine -Segments @(
            @{ T = ' ' + $script:g.Warning + ' '; C = $script:col.Warn }
            @{ T = $hint; C = $script:col.Muted }
        ) -Color $script:col.Bad
    }
    Write-FrameBottom -Color $script:col.Bad
    # Keep stack detail out of the UI but save it, so a dashboard/reporting error is
    # distinguishable from a Gradle or JMH failure.
    $paths = @()
    try {
        if ($script:uiErrorLog) {
            $details = @($_.Exception.ToString(), $_.InvocationInfo.PositionMessage, $_.ScriptStackTrace)
            $details | Set-Content -LiteralPath $script:uiErrorLog -Encoding UTF8
            $paths += @{ K = 'runner error'; V = (Format-Path $script:uiErrorLog) }
        }
    } catch { }
    if ($script:activeLog) { $paths += @{ K = 'diagnostics'; V = (Format-Path $script:activeLog) } }
    if ($paths.Count -gt 0) { Write-PathList $paths }
    Write-Note -Text 'Check the selected JDK, permissions, and network access.'
    Write-Ui ''
} finally {
    Clear-Live
    $env:JAVA_HOME = $originalJavaHome
    Pop-Location
    Write-Ui ''
    if (-not $NoPause) { try { $null = Read-Host '  Press ENTER to close' } catch { } }
}
exit $exitCode
