#requires -Version 5.1
<#
.SYNOPSIS
    Cache Arena Benchmark Studio: Clorine vs Caffeine vs Ehcache on one JMH harness.
.DESCRIPTION
    Runs Clorine's exact four workloads (memoryRead, diskRead, mix, diskWrite) against
    Clorine, Caffeine, and Ehcache, then prints a colour comparison table and exports a
    self-contained HTML report with inline SVG graphs. No Python, no external assets.

    With no -Threads passed, an interactive run asks Single threaded (1) or
    Multi Threaded (8). Pass -Threads to skip the prompt, e.g. for automation.

    Caffeine is memory-only, so it is benchmarked for memoryRead only; its disk cells
    are shown as N/A rather than inventing a fake disk tier.

    Cache sizes come from one preset chosen before the run: small (2 MiB memory,
    128 MiB disk, over-capacity for the working set), medium (64 MiB / 512 MiB),
    or large (256 MiB / 1 GiB). Clorine uses the preset byte budgets directly;
    Caffeine and Ehcache are normalised to the same effective capacities.
.PARAMETER Threads
    1 (single threaded) or 8 (multi threaded). Prompts when omitted on a console.
.PARAMETER Preset
    small, medium, or large. Sizes every library's cache from one preset,
    normalised to Clorine's byte budgets. Prompts when omitted on a console.
.PARAMETER ClorineVersion
    Clorine release tag resolved from JitPack. Defaults to fa7b8a7f3d.
.PARAMETER JavaHome
    Full JDK 21+ root. Defaults to JAVA_HOME / PATH.
.PARAMETER Warmup
    Warmup iterations per benchmark. Default 3 (Clorine's configuration).
.PARAMETER Iterations
    Measurement iterations per benchmark. Default 5 (Clorine's configuration).
.PARAMETER Forks
    JMH forks. Default 2 (Clorine's configuration).
.PARAMETER PayloadBytes
    Payload fixture size. Default 1024 (Clorine's configuration).
.PARAMETER ResultsDirectory
    Report/log directory. Defaults to results.
.PARAMETER NoPause
    Do not wait for ENTER before exiting.
.PARAMETER NoColor
    Disable colours (NO_COLOR=1 also works).
.PARAMETER Ascii
    Use ASCII borders/bars instead of Unicode.
.PARAMETER NoProgress
    Disable the live progress line.
.PARAMETER Rebuild
    Force Gradle to rebuild the benchmark JAR even when sources and build files
    are unchanged. Dependencies stay in Gradle's normal user-level cache.
.PARAMETER Offline
    Resolve dependencies only from Gradle's local cache; do not access the
    network. Use after the first successful connected build.
.EXAMPLE
    .\benchmark.bat
.EXAMPLE
    .\benchmark.ps1 -Threads 8 -NoPause
.EXAMPLE
    .\benchmark.ps1 -JavaHome C:\jdk-21
#>
[CmdletBinding()]
param(
    [string]$JavaHome = $env:JAVA_HOME,
    [ValidateSet(1, 8)][int]$Threads = 1,
    [ValidateSet('small', 'medium', 'large')][string]$Preset = 'medium',
    [ValidateRange(0, 1000)][int]$Warmup = 3,
    [ValidateRange(1, 1000)][int]$Iterations = 5,
    [ValidatePattern('^\d+(ns|us|ms|s|m|h)$')][string]$WarmupTime = '1s',
    [ValidatePattern('^\d+(ns|us|ms|s|m|h)$')][string]$MeasurementTime = '1s',
    [ValidateRange(1, 100)][int]$Forks = 2,
    [ValidateRange(1, 16777216)][int]$PayloadBytes = 1024,
    [ValidateSet('fa7b8a7f3d')][string]$ClorineVersion = 'fa7b8a7f3d',
    [string]$ResultsDirectory = 'results',
    [switch]$Ascii,
    [switch]$NoPause,
    [switch]$NoColor,
    [switch]$NoProgress,
    [switch]$Rebuild,
    [switch]$Offline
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
$script:expectedBuildId = 'clorine-local-module-v7-barrier-isolation'
$clock = [Diagnostics.Stopwatch]::StartNew()
$culture = [Globalization.CultureInfo]::InvariantCulture

$script:width = 76
$script:inner = 74

$script:col = @{
    Frame = 'DarkMagenta'; Brand = 'Cyan'; Strong = 'White'; Text = 'Gray'
    Muted = 'DarkGray'; Ok = 'Green'; Warn = 'Yellow'; Bad = 'Red'
}

$script:unicode = $true
if ($Ascii -or $env:CLORINE_ASCII -eq '1' -or $env:TERM -eq 'dumb') { $script:unicode = $false }
else {
    try { if ([Console]::OutputEncoding.CodePage -ne 65001) { $script:unicode = $false } } catch { $script:unicode = $false }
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
        Dash = [char]0x2014; PlusMinus = [char]0x00B1
        Spin = @([char]0x280B, [char]0x2819, [char]0x2839, [char]0x2838, [char]0x283C, [char]0x2834, [char]0x2826, [char]0x2827)
    }
} else {
    $script:g = @{
        TL = '+'; TR = '+'; BL = '+'; BR = '+'
        H = '-'; V = '|'; MD = '.'; Check = 'v'; Cross = 'x'; Now = '>'
        Full = '#'; Half = '='; Empty = '.'; Up = '^'; Times = 'x'; Warning = '!'
        UpArrow = 'up'; DownArrow = 'down'; Selected = '>'; Dash = '-'; PlusMinus = '+/-'
        Spin = @('|', '/', '-', [string][char]92)
    }
}

function New-Fill { param([string]$Char, [int]$Count) if ($Count -le 0) { return '' } return $Char * $Count }
function Write-Ui { param([string]$Text = '', [string]$Color = 'Gray') if ($script:useColor) { Write-Host $Text -ForegroundColor $Color } else { Write-Host $Text } }
function Write-Part {
    param([string]$Text, [string]$Color = 'Gray')
    if ($Text.Length -eq 0) { return }
    if ($script:useColor) { Write-Host $Text -NoNewline -ForegroundColor $Color } else { Write-Host $Text -NoNewline }
}
function Write-Close { Write-Host '' }

function Write-FrameTop {
    param([string]$Label = '', [string]$Trailing = '', [string]$Color = 'DarkMagenta')
    $script:panelOpen = $true
    Write-Part ('  ' + $script:g.TL) $Color
    if (-not $Label) {
        Write-Part ((New-Fill $script:g.H $script:inner) + $script:g.TR) $Color
        Write-Close; return
    }
    Write-Part ($script:g.H + ' ' + $Label) $script:col.Brand
    $body = $script:g.H + ' ' + $Label
    if ($Trailing) {
        Write-Part ('  ' + $Trailing + ' ') $script:col.Muted
        $body += '  ' + $Trailing + ' '
    } else { Write-Part ' ' $Color; $body += ' ' }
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
    if ($Row -ge 0) { try { [Console]::SetCursorPosition(0, $Row) } catch { return } }
    $budget = $script:inner
    Write-Part ('  ' + $script:g.V) $Color
    foreach ($segment in $Segments) {
        if ($budget -le 0) { break }
        $text = [string]$segment.T
        if ($text.Length -gt $budget) {
            if ($budget -ge 3) { $text = $text.Substring(0, $budget - 2) + '..' } else { $text = $text.Substring(0, $budget) }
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
function Write-Rule { param([string]$Color = 'DarkGray') Write-Ui ('  ' + (New-Fill $script:g.H ($script:width - 2))) $Color }

function Write-IdentityCard {
    param([string]$Title, [string]$Subtitle, [string]$Tag, [string]$Architecture)
    Write-Ui ''
    Write-FrameTop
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
    Write-PanelLine -Segments @(
        @{ T = ' '; C = $script:col.Frame }
        @{ T = $Architecture; C = $script:col.Muted }
    )
    Write-FrameBottom
    Write-Ui ''
}
function Write-KeyValue {
    param([object[]]$Pairs, [int]$ColumnWidth = 24)
    Write-Part '  ' $script:col.Text
    for ($i = 0; $i -lt $Pairs.Count; $i++) {
        $pair = $Pairs[$i]
        $label = [string]$pair.K + ' '
        $value = [string]$pair.V
        $isLast = $i -eq $Pairs.Count - 1
        if ($isLast -and $Pairs.Count -eq 1 -and (2 + $label.Length + $value.Length) -gt $script:width) {
            Write-Part $label $script:col.Muted; Write-Close
            Write-Part ('    ' + $value) $script:col.Strong; Write-Close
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
    $glyph = $script:g.Check; $color = $script:col.Ok
    if ($State -eq 'run') { $glyph = $script:g.Now; $color = $script:col.Brand }
    elseif ($State -eq 'fail') { $glyph = $script:g.Cross; $color = $script:col.Bad }
    $chip = '[{0}/{1}]' -f $Index, $Total
    $fixed = 2 + 1 + 2 + $chip.Length + 2 + 18 + 2
    $room = $script:width - $fixed - $Duration.Length
    if ($Detail.Length -gt $room) { if ($room -lt 4) { $Detail = '' } else { $Detail = $Detail.Substring(0, $room - 1) } }
    $gap = $script:width - $fixed - $Detail.Length - $Duration.Length
    if ($gap -lt 1) { $gap = 1 }
    Write-Part '  ' $script:col.Text
    Write-Part $glyph $color
    Write-Part '  ' $script:col.Text
    Write-Part $chip $script:col.Brand
    Write-Part '  ' $script:col.Text
    Write-Part $Title.PadRight(18) $script:col.Strong
    Write-Part '  ' $script:col.Text
    Write-Part $Detail $script:col.Muted
    Write-Part (New-Fill ' ' $gap) $script:col.Text
    Write-Part $Duration $color
    Write-Close
}
function Split-Text {
    param([string]$Text, [int]$MaxWidth)
    if ($MaxWidth -lt 8) { $MaxWidth = 8 }
    $lines = @(); $current = ''
    foreach ($word in ($Text -split ' ')) {
        if ($word.Length -gt $MaxWidth) {
            if ($current) { $lines += $current; $current = '' }
            while ($word.Length -gt $MaxWidth) { $lines += $word.Substring(0, $MaxWidth); $word = $word.Substring($MaxWidth) }
            $current = $word; continue
        }
        if (-not $current) { $current = $word }
        elseif (($current.Length + 1 + $word.Length) -le $MaxWidth) { $current += ' ' + $word }
        else { $lines += $current; $current = $word }
    }
    if ($current) { $lines += $current }
    return $lines
}
function Write-Note {
    param([string]$Text, [string]$Kind = 'muted')
    $color = $script:col.Muted; $lead = '  '
    if ($Kind -eq 'warn') { $color = $script:col.Warn; $lead = '  ' + $script:g.Warning + ' ' }
    $chunks = @(Split-Text $Text ($script:width - $lead.Length))
    for ($i = 0; $i -lt $chunks.Count; $i++) {
        Write-Part $(if ($i -eq 0) { $lead } else { ' ' * $lead.Length }) $color
        Write-Part $chunks[$i] $color
        Write-Close
    }
}
function Write-PathList {
    param([object[]]$Pairs)
    foreach ($pair in $Pairs) {
        $line = '  ' + [string]$pair.K + ' ' + [string]$pair.V
        if ($line.Length -le $script:width) {
            Write-Part ('  ' + [string]$pair.K + ' ') $script:col.Muted
            Write-Part ([string]$pair.V) $script:col.Strong
            Write-Close
        } else {
            Write-Part ('  ' + [string]$pair.K) $script:col.Muted; Write-Close
            Write-Part ('    ' + [string]$pair.V) $script:col.Strong; Write-Close
        }
    }
}

function Test-InteractiveConsole {
    if ($Host.Name -ne 'ConsoleHost') { return $false }
    try { if ([Console]::IsInputRedirected) { return $false }; if ([Console]::IsOutputRedirected) { return $false } } catch { return $false }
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
    if (-not $script:liveDirty) { return }
    try { Write-Part ([string][char]13 + (New-Fill ' ' ($script:liveWidth + 1)) + [string][char]13) $script:col.Text } catch { }
    $script:liveDirty = $false
}

function Test-CursorAddressing {
    param([int]$ExpectedMinimum = 4)
    try {
        $row = [Console]::CursorTop
        if ($row -lt $ExpectedMinimum) { return $false }
        [Console]::SetCursorPosition(0, $row)
        return ([Console]::CursorTop -eq $row)
    } catch { return $false }
}
function Get-BenchmarkTypeOptions {
    return @(
        @{ Value = 1; Label = 'Single threaded'; Hint = '1 worker thread for every workload' }
        @{ Value = 8; Label = 'Multi Threaded'; Hint = '8 worker threads for every workload' }
    )
}
function Write-BenchmarkTypeChoice {
    param([hashtable]$Option, [bool]$IsSelected, [bool]$IsConfirmed, [int]$Row = -1)
    $marker = ' '; $markerColor = $script:col.Muted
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
    Write-PanelRow ' Run every library single threaded or with eight JMH workers?'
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
    Write-PanelRow ' Run every library single threaded or with eight JMH workers?'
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
    Write-Close; Write-Ui ''
    return $Selected
}
function Select-BenchmarkType {
    $options = Get-BenchmarkTypeOptions
    $selected = 0
    $chosen = $null
    if (Test-CursorAddressing) {
        try { $chosen = Show-BenchmarkTypePicker -Options $options -Selected $selected } catch { $chosen = $null; Write-Ui '' }
    }
    if ($null -eq $chosen) { $chosen = Read-BenchmarkTypeChoice -Options $options -Selected $selected }
    return [int]$options[$chosen].Value
}
function Get-CachePresetOptions {
    return @(
        @{ Value = 'small'; Label = 'Small'; Hint = '2 MiB mem · 128 MiB disk · over-capacity' }
        @{ Value = 'medium'; Label = 'Medium'; Hint = '64 MiB mem · 512 MiB disk · resident' }
        @{ Value = 'large'; Label = 'Large'; Hint = '256 MiB mem · 1 GiB disk · resident' }
    )
}
function Write-CachePresetChoice {
    param([hashtable]$Option, [bool]$IsSelected, [bool]$IsConfirmed, [int]$Row = -1)
    $marker = ' '; $markerColor = $script:col.Muted
    if ($IsConfirmed) { $marker = $script:g.Check; $markerColor = $script:col.Ok }
    elseif ($IsSelected) { $marker = $script:g.Selected; $markerColor = $script:col.Brand }
    $labelColor = if ($IsSelected -or $IsConfirmed) { $script:col.Strong } else { $script:col.Text }
    Write-PanelLine -Row $Row -Segments @(
        @{ T = ' ' + $marker + '  '; C = $markerColor }
        @{ T = ([string]$Option.Label).PadRight(18) + ' '; C = $labelColor }
        @{ T = [string]$Option.Hint; C = $script:col.Muted }
    )
}
function Show-CachePresetPicker {
    param([object[]]$Options, [int]$Selected)
    Write-FrameTop -Label 'SELECT CACHE SIZE'
    $bodyTop = [Console]::CursorTop
    Write-PanelRow ' Which cache size should every library benchmark with?'
    Write-PanelRow ''
    for ($i = 0; $i -lt $Options.Count; $i++) {
        Write-CachePresetChoice -Option $Options[$i] -IsSelected ($Selected -eq $i) -IsConfirmed $false
    }
    Write-PanelRow ''
    $arrows = if ($script:unicode) { $script:g.UpArrow + ' ' + $script:g.DownArrow } else { $script:g.UpArrow + '/' + $script:g.DownArrow }
    Write-PanelRow (' ' + $arrows + '  move    ENTER  confirm    1 / 2 / 3  shortcut')
    $done = $false
    while (-not $done) {
        $key = [Console]::ReadKey($true)
        $moved = $false
        switch ($key.Key) {
            'UpArrow' { if ($Selected -gt 0) { $Selected--; $moved = $true } }
            'DownArrow' { if ($Selected -lt ($Options.Count - 1)) { $Selected++; $moved = $true } }
            'Enter' { $done = $true }
            default {
                $pressed = [string]$key.KeyChar
                if ($pressed -in @('1', 's', 'S')) { $Selected = 0; $done = $true }
                elseif ($pressed -in @('2', 'm', 'M')) { $Selected = 1; $done = $true }
                elseif ($pressed -in @('3', 'l', 'L')) { $Selected = 2; $done = $true }
            }
        }
        if ($moved) {
            for ($i = 0; $i -lt $Options.Count; $i++) {
                Write-CachePresetChoice -Row ($bodyTop + 2 + $i) -Option $Options[$i] -IsSelected ($Selected -eq $i) -IsConfirmed $false
            }
        }
    }
    Write-PanelRow '' -Row $bodyTop
    Write-CachePresetChoice -Row ($bodyTop + 1) -Option $Options[$Selected] -IsSelected $false -IsConfirmed $true
    Write-PanelRow '' -Row ($bodyTop + 2)
    Write-PanelRow ' change any time with -Preset small, medium or large' -Row ($bodyTop + 3) -Color $script:col.Muted
    Write-PanelRow '' -Row ($bodyTop + 4)
    [Console]::SetCursorPosition(0, $bodyTop + 6)
    Write-FrameBottom
    [Console]::SetCursorPosition(0, $bodyTop + 7)
    Write-Part (New-Fill ' ' ($script:width + 2)) $script:col.Text
    [Console]::SetCursorPosition(0, $bodyTop + 7)
    Write-Ui ''
    return $Selected
}
function Read-CachePresetChoice {
    param([object[]]$Options, [int]$Selected)
    Write-FrameTop -Label 'SELECT CACHE SIZE'
    Write-PanelRow ' Which cache size should every library benchmark with?'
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
        $answer = Read-Host ('  Select 1, 2 or 3, ENTER for ' + $Options[$Selected].Label)
        if ($null -eq $answer) { break }
        $answer = ([string]$answer).Trim()
        if ($answer -eq '1' -or $answer -in @('s', 'S')) { $Selected = 0; break }
        if ($answer -eq '' -or $answer -eq '2' -or $answer -in @('m', 'M')) { $Selected = 1; break }
        if ($answer -eq '3' -or $answer -in @('l', 'L')) { $Selected = 2; break }
        Write-Note -Text 'Enter 1, 2 or 3, or press ENTER to keep the default.'
    }
    $chosen = $Options[$Selected]
    Write-Ui ''
    Write-Part ('  ' + $script:g.Check + '  ') $script:col.Ok
    Write-Part ([string]$chosen.Label) $script:col.Strong
    Write-Part ('  ' + [string]$chosen.Hint) $script:col.Muted
    Write-Close; Write-Ui ''
    return $Selected
}
function Select-CachePreset {
    $options = Get-CachePresetOptions
    $selected = 1
    $chosen = $null
    if (Test-CursorAddressing) {
        try { $chosen = Show-CachePresetPicker -Options $options -Selected $selected } catch { $chosen = $null; Write-Ui '' }
    }
    if ($null -eq $chosen) { $chosen = Read-CachePresetChoice -Options $options -Selected $selected }
    return [string]$options[$chosen].Value
}

# ---------------------------------------------------------------------------------
# Formatting helpers
# ---------------------------------------------------------------------------------
function Format-Elapsed { param([TimeSpan]$Elapsed) return ('{0:00}:{1:00}:{2:00}' -f [int][Math]::Floor($Elapsed.TotalHours), $Elapsed.Minutes, $Elapsed.Seconds) }
function Format-Path {
    param([string]$Path)
    if (-not $Path) { return '' }
    if ($PSScriptRoot -and $Path.StartsWith($PSScriptRoot, [StringComparison]::OrdinalIgnoreCase)) {
        $relative = $Path.Substring($PSScriptRoot.Length).TrimStart([IO.Path]::DirectorySeparatorChar, [IO.Path]::AltDirectorySeparatorChar)
        if ($relative) { return $relative }
    }
    return $Path
}
function Format-Count {
    param([double]$Value)
    if ($Value -ge 100) { return $Value.ToString('N0', $culture) }
    if ($Value -ge 1) { return $Value.ToString('N2', $culture) }
    if ($Value -ge 0.001 -or $Value -eq 0) { return $Value.ToString('N3', $culture) }
    return $Value.ToString('0.##e+0', $culture)
}
function Format-Quantity {
    param([double]$Value, [string]$Unit, [int]$Width = 16)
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
function Format-Percent {
    param([double]$Value)
    if ($Value -ge 9999.5) { return '>9999%' }
    if ($Value -ge 100) { return ('{0:N0}%' -f $Value) }
    return ('{0:N1}%' -f $Value)
}
function ConvertTo-NativeArgument {
    param([AllowEmptyString()][string]$Value)
    if ($Value.Length -gt 0 -and $Value -notmatch '[\s"]') { return $Value }
    $escaped = [regex]::Replace($Value, '(\\*)"', '$1$1\"')
    $escaped = [regex]::Replace($escaped, '(\\+)$', '$1$1')
    return '"' + $escaped + '"'
}
function Update-JmhStatus {
    param([string]$Line, [hashtable]$Status)
    if ($Line -match '^# Run progress:\s+([\d.]+)% complete(?:,\s*ETA (.*))?') {
        $Status.Percent = [Math]::Min(99.0, [double]::Parse($Matches[1], $culture))
        if ($Matches[2]) { $Status.Eta = $Matches[2].TrimEnd('.') }
    } elseif ($Line -match '^# Benchmark:\s+(\S+)') {
        $name = ($Matches[1] -split '\.')[-1]
        $Status.Workload = $name
        $Status.Seen[$name] = $true
    } elseif ($Line -match '^# Fork:\s+(\d+ of \d+)') { $Status.Fork = $Matches[1] }
    elseif ($Line -match '^# Warmup Iteration\s+(\d+)') { $Status.Detail = 'warmup ' + $Matches[1] }
    elseif ($Line -match '^Iteration\s+(\d+)') { $Status.Detail = 'iteration ' + $Matches[1] }
}

function New-LiveSegments {
    param(
        [switch]$Jmh, [int]$StepIndex, [int]$StepTotal, [string]$StepTitle,
        [string]$Library, [hashtable]$State, [string]$Elapsed, [int]$Frame, [int]$BarWidth = 16
    )
    $chip = '[{0}/{1}]' -f $StepIndex, $StepTotal
    $spin = $script:g.Spin[$Frame % $script:g.Spin.Count]
    $segments = @(
        @{ T = '  '; C = $script:col.Text }
        @{ T = $spin; C = $script:col.Brand }
        @{ T = '  ' + $chip + '  '; C = $script:col.Brand }
        @{ T = $Library.PadRight(9); C = $script:col.Strong }
    )
    if ($Jmh) {
        $filled = [int][Math]::Round($BarWidth * $State.Percent / 100.0)
        $bar = (New-Fill $script:g.Full $filled) + (New-Fill $script:g.Empty ($BarWidth - $filled))
        $segments += @{ T = '[' + $bar + '] ' + ('{0,3}%' -f [int]$State.Percent) + '  '; C = $script:col.Muted }
        $segments += @{ T = (Format-WorkloadName $State.Workload); C = $script:col.Strong }
        $meta = $State.Detail
        if ($State.Eta) { $meta = 'ETA ' + $State.Eta } elseif ($State.Fork) { $meta = 'fork ' + $State.Fork }
        $segments += @{ T = '  ' + $script:g.MD + ' ' + $meta; C = $script:col.Muted }
    } else {
        $segments += @{ T = $StepTitle.PadRight(14); C = $script:col.Strong }
        $segments += @{ T = '  ' + $State.Detail; C = $script:col.Muted }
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
        [string]$Library,
        [string]$Activity,
        [string]$WorkingDirectory = $PSScriptRoot,
        [switch]$Jmh
    )
    $script:activeLog = $LogPath
    $info = New-Object Diagnostics.ProcessStartInfo
    $info.FileName = $FilePath
    $argumentText = (@($Arguments | ForEach-Object { ConvertTo-NativeArgument $_ }) -join ' ')
    if ($script:onWindows -and [IO.Path]::GetExtension($FilePath) -eq '.bat') {
        $info.FileName = $env:ComSpec
        $info.Arguments = '/d /s /c ""' + $FilePath + '" ' + $argumentText + '"'
    } else { $info.Arguments = $argumentText }
    $info.WorkingDirectory = $WorkingDirectory
    $info.UseShellExecute = $false
    $info.CreateNoWindow = $true
    $info.RedirectStandardOutput = $true
    $info.RedirectStandardError = $true
    $process = New-Object Diagnostics.Process
    $process.StartInfo = $info
    # Share read/write access so diagnostics can be read even while the log is
    # still open. This matters on the failure path, where we extract the Java
    # root cause before the process wrapper exits.
    $logStream = New-Object IO.FileStream($LogPath, [IO.FileMode]::Create, [IO.FileAccess]::Write, [IO.FileShare]::ReadWrite)
    $writer = New-Object IO.StreamWriter($logStream, (New-Object Text.UTF8Encoding($false)))
    $writer.AutoFlush = $true
    $timer = [Diagnostics.Stopwatch]::StartNew()
    $state = @{
        Percent = 0.0; Workload = 'starting'; Detail = 'preparing JVM'; Eta = ''
        Fork = ''; Seen = @{}
    }
    $frame = 0
    $barWidth = 16
    try {
        $null = $process.Start()
        $outTask = $process.StandardOutput.ReadLineAsync()
        $errTask = $process.StandardError.ReadLineAsync()
        while ($null -ne $outTask -or $null -ne $errTask -or -not $process.HasExited) {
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
                        -StepTitle $StepTitle -Library $Library -State $state `
                        -Elapsed (Format-Elapsed $timer.Elapsed) -Frame $frame -BarWidth $barWidth)
                $frame++
            }
            if (-not $process.HasExited -or $null -ne $outTask -or $null -ne $errTask) { Start-Sleep -Milliseconds 150 }
        }
        $process.WaitForExit()
        if ($process.ExitCode -ne 0) {
            $script:lastFailureLog = $LogPath
            $writer.Flush()
            $failureHint = Get-FailureHint $LogPath
            if ($failureHint) {
                throw "$Activity failed (exit $($process.ExitCode)): $failureHint"
            }
            throw "$Activity failed (exit $($process.ExitCode))."
        }
    } finally {
        Clear-Live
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
function Get-FailureHint {
    param([string]$LogPath)
    if (-not $LogPath -or -not (Test-Path -LiteralPath $LogPath -PathType Leaf)) { return '' }
    try {
        $noise = '^(#|$|\s*[>+]|Starting a Gradle Daemon|Downloading|REMEMBER:|[0-9]+% )'
        $lines = @(Get-Content -LiteralPath $LogPath |
            ForEach-Object { ($_ -replace '^\[stderr\]\s*', '').Trim() } |
            Where-Object { $_ -and $_ -notmatch $noise })
        if ($lines.Count -eq 0) { return '' }

        # JMH prints its own RunnerException/BenchmarkException wrapper, while
        # the useful fixture/JVM cause can be the direct exception, a
        # "Caused by:" entry, or a "Suppressed:" entry. Prefer concrete
        # non-JMH exception lines; stack frames ("at ...") are not candidates.
        $exceptionPattern = '^(?:(?:Caused by|Suppressed):\s*)?(?:[\w$]+\.)+[\w$]*(?:Exception|Error)(?::.*)?$'
        $candidates = @($lines | Where-Object { $_ -match $exceptionPattern })
        if ($candidates.Count -eq 0) {
            $fallback = @($lines | Where-Object { $_ -match '(?i)error|exception|failed|no matching|invalid' })
            if ($fallback.Count -gt 0) { $hint = $fallback[$fallback.Count - 1] }
            else { $hint = $lines[$lines.Count - 1] }
        } else {
            $wrapperPattern = '^(?:(?:Caused by|Suppressed):\s*)?(?:org\.openjdk\.jmh\.|java\.lang\.reflect\.InvocationTargetException|java\.util\.concurrent\.(?:Execution|Completion)Exception|java\.lang\.RuntimeException(?::|$))'
            $concrete = @($candidates | Where-Object { $_ -notmatch $wrapperPattern })
            if ($concrete.Count -gt 0) { $hint = $concrete[$concrete.Count - 1] }
            else { $hint = $candidates[$candidates.Count - 1] }
        }
        $hint = ($hint -replace '^(?:Caused by|Suppressed):\s*', '').Trim()
        if ($hint.Length -gt 420) { $hint = $hint.Substring(0, 417) + '...' }
        return $hint
    } catch { return '' }
}

# ---------------------------------------------------------------------------------
# Results
# ---------------------------------------------------------------------------------
$script:workloads = @(
    @{ Key = 'memoryRead'; Name = 'Memory read'; Description = 'In-memory L1 hit' }
    @{ Key = 'diskRead'; Name = 'Disk read'; Description = 'L2 disk read' }
    @{ Key = 'mix'; Name = 'Mix 75R/25W'; Description = '75% read / 25% write' }
    @{ Key = 'diskWrite'; Name = 'Disk write'; Description = 'Write + durability barrier' }
)
$script:workloadNames = @{
    memoryRead = 'Memory read'; diskRead = 'Disk read'
    mix = 'Mix 75R/25W'; diskWrite = 'Disk write'
}
function Format-WorkloadName {
    param([string]$Method)
    if ($script:workloadNames.ContainsKey($Method)) { return $script:workloadNames[$Method] }
    return [regex]::Replace($Method, '([a-z0-9])([A-Z])', '$1 $2')
}
function Read-JmhResults {
    param([string]$JsonPath)
    $parsed = Get-Content -LiteralPath $JsonPath -Raw | ConvertFrom-Json
    foreach ($row in $parsed) {
        if ($null -eq $row) { continue }
        if ($row.primaryMetric.score -is [array]) { throw "Expected one numeric score per JMH row. Check the report: $JsonPath" }
        Write-Output $row
    }
}
function Get-JmhScores {
    param([string]$JsonPath)
    $scores = @{}
    foreach ($row in @(Read-JmhResults -JsonPath $JsonPath)) {
        $method = ($row.benchmark -split '\.')[-1]
        $score = [double]$row.primaryMetric.score
        $error = 0.0
        $parsedError = 0.0
        if ([double]::TryParse([string]$row.primaryMetric.scoreError, [Globalization.NumberStyles]::Float, $culture, [ref]$parsedError)) {
            if (-not [double]::IsNaN($parsedError) -and -not [double]::IsInfinity($parsedError)) { $error = $parsedError }
        }
        $scores[$method] = [pscustomobject]@{
            Score = $score; Error = $error; Unit = [string]$row.primaryMetric.scoreUnit
            Relative = if ($score -gt 0) { ($error / $score) * 100.0 } else { $null }
        }
    }
    return $scores
}

function Show-ComparisonTable {
    param([object[]]$Libraries, [hashtable]$Results)
    $available = @($Libraries | Where-Object { $_.Available })
    $nameWidth = 14
    $cellWidth = [int][Math]::Floor(($script:inner - 1 - $nameWidth) / [Math]::Max(1, $available.Count))
    if ($cellWidth -gt 24) { $cellWidth = 24 }

    Write-Ui ''
    Write-FrameTop -Label 'RESULTS' -Trailing 'throughput' -Color $script:col.Frame
    $segments = @(
        @{ T = ' '; C = $script:col.Frame }
        @{ T = 'WORKLOAD'.PadRight($nameWidth); C = $script:col.Muted }
    )
    foreach ($library in $available) {
        $segments += @{ T = $library.Name.ToUpperInvariant().PadLeft($cellWidth); C = $script:col.Muted }
    }
    Write-PanelLine -Segments $segments -Color $script:col.Frame

    # One workload row plus a quieter CI row beneath it, so three libraries and
    # their confidence intervals fit the 74-character panel without truncation.
    foreach ($workload in $script:workloads) {
        $rowScores = @{}
        foreach ($library in $available) {
            $entry = $Results[$library.Id]
            if ($null -ne $entry -and $entry.Scores.ContainsKey($workload.Key)) {
                $rowScores[$library.Id] = [double]$entry.Scores[$workload.Key].Score
            }
        }
        $best = 0.0
        if ($rowScores.Count -gt 0) { $best = ($rowScores.Values | Measure-Object -Maximum).Maximum }

        $valueSegments = @(
            @{ T = ' '; C = $script:col.Frame }
            @{ T = $workload.Name.PadRight($nameWidth); C = $script:col.Strong }
        )
        $ciSegments = @(
            @{ T = ' '; C = $script:col.Frame }
            @{ T = ''.PadRight($nameWidth); C = $script:col.Frame }
        )
        foreach ($library in $available) {
            if (-not $rowScores.ContainsKey($library.Id)) {
                $valueSegments += @{ T = 'N/A'.PadLeft($cellWidth); C = $script:col.Muted }
                $ciSegments += @{ T = 'no disk tier'.PadLeft($cellWidth); C = $script:col.Muted }
                continue
            }
            $score = $Results[$library.Id].Scores[$workload.Key]
            $unit = if ($score.Unit -eq 'ops/s') { 'ops/s' } else { $score.Unit }
            $text = Format-Quantity -Value $score.Score -Unit $unit -Width $cellWidth
            $isBest = $rowScores.Count -gt 1 -and $score.Score -eq $best
            $color = if ($isBest) { $script:col.Ok } else { $script:col.Strong }
            $valueSegments += @{ T = $text.PadLeft($cellWidth); C = $color }
            $ci = '--'
            if ($null -ne $score.Relative) { $ci = $script:g.PlusMinus + (Format-Percent $score.Relative) }
            $ciSegments += @{ T = $ci.PadLeft($cellWidth); C = $script:col.Muted }
        }
        Write-PanelLine -Segments $valueSegments -Color $script:col.Frame
        Write-PanelLine -Segments $ciSegments -Color $script:col.Frame
    }
    Write-FrameBottom -Color $script:col.Frame

    Write-Ui ''
    Write-Part ('  ' + $script:g.Full + ' highest throughput    ') $script:col.Ok
    Write-Part ($script:g.Full + ' CI is the 99.9% half-width') $script:col.Muted
    Write-Close
}


$script:libColors = @{
    clorine  = '#12A594'
    caffeine = '#F2A93B'
    ehcache  = '#3B82C4'
}
function ConvertTo-HtmlEncoded { param([string]$Text) return [System.Net.WebUtility]::HtmlEncode($Text) }
function Format-HtmlNumber {
    param([double]$Value)
    if ($Value -ge 1000000000) { return ('{0:N2}B' -f ($Value / 1000000000)) }
    if ($Value -ge 1000000) { return ('{0:N2}M' -f ($Value / 1000000)) }
    if ($Value -ge 1000) { return ('{0:N1}k' -f ($Value / 1000)) }
    return ('{0:N0}' -f $Value)
}
function Format-HtmlFull {
    param([double]$Value)
    return $Value.ToString('N0', $culture)
}
function Get-NiceCeiling {
    param([double]$Value)
    if ($Value -le 0) { return 1.0 }
    $exponent = [Math]::Floor([Math]::Log10($Value))
    $fraction = $Value / [Math]::Pow(10, $exponent)
    $niceFraction = 10.0
    foreach ($candidate in @(1.0, 1.25, 1.5, 2.0, 2.5, 3.0, 4.0, 5.0, 6.0, 8.0, 10.0)) {
        if ($fraction -le $candidate) { $niceFraction = $candidate; break }
    }
    return $niceFraction * [Math]::Pow(10, $exponent)
}
function ConvertTo-Invariant {
    param([double]$Value)
    return $Value.ToString('0.###', $culture)
}

function New-BarChartSvg {
    param(
        [hashtable]$Workload,
        [object[]]$Libraries,
        [hashtable]$Results,
        [int]$Width = 560,
        [int]$Height = 340
    )
    $available = @($Libraries | Where-Object { $_.Available })
    $marginLeft = 72; $marginRight = 20; $marginTop = 30; $marginBottom = 62
    $plotWidth = $Width - $marginLeft - $marginRight
    $plotHeight = $Height - $marginTop - $marginBottom

    $scores = @()
    foreach ($library in $available) {
        $entry = $Results[$library.Id]
        if ($null -ne $entry -and $entry.Scores.ContainsKey($Workload.Key)) {
            $scores += [pscustomobject]@{
                Library = $library
                Score = [double]$entry.Scores[$Workload.Key].Score
                Error = [double]$entry.Scores[$Workload.Key].Error
                HasData = $true
            }
        } else {
            $scores += [pscustomobject]@{ Library = $library; Score = 0.0; Error = 0.0; HasData = $false }
        }
    }
    $maxTop = 0.0
    foreach ($point in $scores) {
        if ($point.HasData -and ($point.Score + $point.Error) -gt $maxTop) { $maxTop = $point.Score + $point.Error }
    }
    $axisMax = Get-NiceCeiling ($maxTop * 1.06)
    if ($axisMax -le 0) { $axisMax = 1.0 }

    $svg = New-Object Text.StringBuilder
    [void]$svg.AppendLine(('<svg viewBox="0 0 {0} {1}" role="img" aria-label="{2} throughput" xmlns="http://www.w3.org/2000/svg">' -f $Width, $Height, (ConvertTo-HtmlEncoded $Workload.Name)))
    [void]$svg.AppendLine('<rect width="100%" height="100%" fill="#101623" rx="12"/>')

    $gridLines = 5
    for ($i = 0; $i -le $gridLines; $i++) {
        $value = $axisMax * $i / $gridLines
        $y = $marginTop + $plotHeight - ($plotHeight * $i / $gridLines)
        $yText = ConvertTo-Invariant $y
        [void]$svg.AppendLine(('<line x1="{0}" y1="{1}" x2="{2}" y2="{1}" stroke="#253049" stroke-width="1"/>' -f $marginLeft, $yText, ($marginLeft + $plotWidth)))
        [void]$svg.AppendLine(('<text x="{0}" y="{1}" fill="#8a96b3" font-size="11" text-anchor="end" dominant-baseline="middle">{2}</text>' -f ($marginLeft - 10), $yText, (Format-HtmlNumber $value)))
    }

    $groupWidth = $plotWidth / [Math]::Max(1, $available.Count)
    $barWidth = [Math]::Min(116, $groupWidth * 0.5)
    for ($index = 0; $index -lt $available.Count; $index++) {
        $library = $available[$index]
        $point = $scores[$index]
        $centerX = $marginLeft + $groupWidth * ($index + 0.5)
        $barX = $centerX - $barWidth / 2
        $color = $script:libColors[$library.Id]
        if (-not $point.HasData) {
            $baseY = $marginTop + $plotHeight
            [void]$svg.AppendLine(('<line x1="{0}" y1="{1}" x2="{2}" y2="{1}" stroke="#39445e" stroke-width="3" stroke-dasharray="6 5"/>' -f $barX, (ConvertTo-Invariant $baseY), (ConvertTo-Invariant ($barX + $barWidth))))
            [void]$svg.AppendLine(('<text x="{0}" y="{1}" fill="#6f7b96" font-size="12" text-anchor="middle">N/A</text>' -f (ConvertTo-Invariant $centerX), (ConvertTo-Invariant ($baseY - 14))))
        } else {
            $barHeight = $plotHeight * ($point.Score / $axisMax)
            $barY = $marginTop + $plotHeight - $barHeight
            [void]$svg.AppendLine(('<rect x="{0}" y="{1}" width="{2}" height="{3}" rx="5" fill="{4}"/>' -f (ConvertTo-Invariant $barX), (ConvertTo-Invariant $barY), (ConvertTo-Invariant $barWidth), (ConvertTo-Invariant ([Math]::Max(0.6, $barHeight))), $color))
            $errPx = $plotHeight * ($point.Error / $axisMax)
            $topY = $barY - $errPx
            $bottomY = [Math]::Min($marginTop + $plotHeight, $barY + $errPx)
            if ($errPx -gt 0.5) {
                [void]$svg.AppendLine(('<line x1="{0}" y1="{1}" x2="{0}" y2="{2}" stroke="#d7deed" stroke-width="1.5"/>' -f (ConvertTo-Invariant $centerX), (ConvertTo-Invariant $topY), (ConvertTo-Invariant $bottomY)))
                [void]$svg.AppendLine(('<line x1="{0}" y1="{1}" x2="{2}" y2="{1}" stroke="#d7deed" stroke-width="1.5"/>' -f (ConvertTo-Invariant ($centerX - 11)), (ConvertTo-Invariant $topY), (ConvertTo-Invariant ($centerX + 11))))
                [void]$svg.AppendLine(('<line x1="{0}" y1="{1}" x2="{2}" y2="{1}" stroke="#d7deed" stroke-width="1.5"/>' -f (ConvertTo-Invariant ($centerX - 11)), (ConvertTo-Invariant $bottomY), (ConvertTo-Invariant ($centerX + 11))))
            }
            $labelY = [Math]::Max(15, $topY - 9)
            [void]$svg.AppendLine(('<text x="{0}" y="{1}" fill="#f2f5fb" font-size="13" font-weight="700" text-anchor="middle">{2}</text>' -f (ConvertTo-Invariant $centerX), (ConvertTo-Invariant $labelY), (Format-HtmlNumber $point.Score)))
            [void]$svg.AppendLine(('<text x="{0}" y="{1}" fill="#aab4cc" font-size="10" text-anchor="middle">ops/s</text>' -f (ConvertTo-Invariant $centerX), (ConvertTo-Invariant ($labelY + 14))))
        }
        [void]$svg.AppendLine(('<text x="{0}" y="{1}" fill="#e7ecf7" font-size="13" font-weight="600" text-anchor="middle">{2}</text>' -f (ConvertTo-Invariant $centerX), ($Height - 34), (ConvertTo-HtmlEncoded $library.Name)))
        [void]$svg.AppendLine(('<text x="{0}" y="{1}" fill="#6f7b96" font-size="10" text-anchor="middle">{2}</text>' -f (ConvertTo-Invariant $centerX), ($Height - 18), (ConvertTo-HtmlEncoded $library.Role)))
    }
    [void]$svg.AppendLine('</svg>')
    return $svg.ToString()
}

function New-RelativeChartSvg {
    param(
        [object[]]$Libraries,
        [hashtable]$Results,
        [int]$Width = 1180
    )
    $clorine = $Results['clorine']
    $rows = @()
    foreach ($workload in $script:workloads) {
        if ($null -eq $clorine -or -not $clorine.Scores.ContainsKey($workload.Key)) { continue }
        $baseline = [double]$clorine.Scores[$workload.Key].Score
        if ($baseline -le 0) { continue }
        foreach ($library in @($Libraries | Where-Object { $_.Available })) {
            $entry = $Results[$library.Id]
            if ($null -eq $entry -or -not $entry.Scores.ContainsKey($workload.Key)) { continue }
            $score = [double]$entry.Scores[$workload.Key].Score
            $rows += [pscustomobject]@{
                Label = $workload.Name + ' - ' + $library.Name
                Library = $library
                Ratio = ($score / $baseline) * 100.0
            }
        }
    }
    $rowHeight = 34
    $marginTop = 20; $marginBottom = 46; $marginLeft = 210; $marginRight = 90
    $height = $marginTop + $marginBottom + [Math]::Max(1, $rows.Count) * $rowHeight
    $plotWidth = $Width - $marginLeft - $marginRight
    $maxRatio = 10.0
    foreach ($row in $rows) { if ($row.Ratio -gt $maxRatio) { $maxRatio = $row.Ratio } }
    $axisMax = Get-NiceCeiling ($maxRatio * 1.1)

    $svg = New-Object Text.StringBuilder
    [void]$svg.AppendLine(('<svg viewBox="0 0 {0} {1}" role="img" aria-label="Relative throughput" xmlns="http://www.w3.org/2000/svg">' -f $Width, $height))
    [void]$svg.AppendLine('<rect width="100%" height="100%" fill="#101623" rx="12"/>')
    for ($i = 0; $i -le 4; $i++) {
        $value = $axisMax * $i / 4
        $x = $marginLeft + $plotWidth * $i / 4
        [void]$svg.AppendLine(('<line x1="{0}" y1="{1}" x2="{0}" y2="{2}" stroke="#253049" stroke-width="1"/>' -f (ConvertTo-Invariant $x), $marginTop, ($marginTop + $rows.Count * $rowHeight)))
        [void]$svg.AppendLine(('<text x="{0}" y="{1}" fill="#8a96b3" font-size="11" text-anchor="middle">{2}%</text>' -f (ConvertTo-Invariant $x), ($height - 20), (Format-HtmlNumber $value)))
    }
    $baselineX = $marginLeft + $plotWidth * (100.0 / $axisMax)
    [void]$svg.AppendLine(('<line x1="{0}" y1="{1}" x2="{0}" y2="{2}" stroke="#12A594" stroke-width="1.5" stroke-dasharray="5 4"/>' -f (ConvertTo-Invariant $baselineX), $marginTop, ($marginTop + $rows.Count * $rowHeight)))
    for ($i = 0; $i -lt $rows.Count; $i++) {
        $row = $rows[$i]
        $y = $marginTop + $i * $rowHeight
        $barWidth = [Math]::Max(1.0, $plotWidth * ($row.Ratio / $axisMax))
        $color = $script:libColors[$row.Library.Id]
        [void]$svg.AppendLine(('<text x="{0}" y="{1}" fill="#d6deef" font-size="12" text-anchor="end" dominant-baseline="middle">{2}</text>' -f ($marginLeft - 12), (ConvertTo-Invariant ($y + $rowHeight / 2)), (ConvertTo-HtmlEncoded $row.Label)))
        [void]$svg.AppendLine(('<rect x="{0}" y="{1}" width="{2}" height="20" rx="4" fill="{3}"/>' -f $marginLeft, (ConvertTo-Invariant ($y + 7)), (ConvertTo-Invariant $barWidth), $color))
        [void]$svg.AppendLine(('<text x="{0}" y="{1}" fill="#f2f5fb" font-size="12" font-weight="700" dominant-baseline="middle">{2}%</text>' -f (ConvertTo-Invariant ($marginLeft + $barWidth + 9)), (ConvertTo-Invariant ($y + 17)), (ConvertTo-Invariant $row.Ratio)))
    }
    [void]$svg.AppendLine('</svg>')
    return $svg.ToString()
}

function New-HtmlReport {
    param(
        [string]$Path,
        [object[]]$Libraries,
        [hashtable]$Results,
        [hashtable]$Meta
    )
    $available = @($Libraries | Where-Object { $_.Available })
    $sb = New-Object Text.StringBuilder
    [void]$sb.AppendLine('<!DOCTYPE html>')
    [void]$sb.AppendLine('<html lang="en"><head><meta charset="utf-8">')
    [void]$sb.AppendLine('<meta name="viewport" content="width=device-width, initial-scale=1">')
    [void]$sb.AppendLine('<title>Cache Arena - Clorine vs Caffeine vs Ehcache</title>')
    [void]$sb.AppendLine(@'
<style>
:root{--bg:#0b101b;--card:#121a2b;--line:#24304a;--text:#e8edf8;--muted:#8a96b3;--accent:#12A594}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);font:15px/1.55 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Helvetica,Arial,sans-serif}
.wrap{max-width:1240px;margin:0 auto;padding:36px 26px 64px}
h1{font-size:30px;margin:0 0 6px;letter-spacing:-.02em}h1 .dot{color:var(--accent)}
.sub{color:var(--muted);margin:0 0 26px}.badge{display:inline-block;padding:3px 10px;border:1px solid var(--line);border-radius:999px;color:var(--muted);font-size:12px;margin-left:8px;vertical-align:middle}
.grid{display:grid;gap:18px}.meta{grid-template-columns:repeat(auto-fit,minmax(150px,1fr));margin-bottom:26px}
.card{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:18px 20px}
.meta .k{color:var(--muted);font-size:11px;text-transform:uppercase;letter-spacing:.08em}.meta .v{font-size:16px;font-weight:600;margin-top:4px}
.legend{display:flex;gap:20px;flex-wrap:wrap;margin:0 0 22px}.legend span{display:inline-flex;align-items:center;gap:8px;color:#cfd8ec;font-size:13px}
.swatch{width:13px;height:13px;border-radius:4px;display:inline-block}
.tablewrap{overflow-x:auto;margin-bottom:30px}table{width:100%;border-collapse:collapse;min-width:760px}
th,td{padding:13px 14px;text-align:right;border-bottom:1px solid var(--line);white-space:nowrap}th:first-child,td:first-child{text-align:left}
thead th{color:var(--muted);font-size:11px;text-transform:uppercase;letter-spacing:.07em;border-bottom:1px solid #33405f}
tbody tr:hover{background:#162036}.best{color:#5ee0b5;font-weight:700}.na{color:#5d6880}.ci{color:var(--muted);font-size:12px}
.wl{font-weight:600}.wl small{display:block;color:var(--muted);font-weight:400;font-size:12px}
.charts{grid-template-columns:repeat(auto-fit,minmax(480px,1fr));margin-bottom:28px}.chart{padding:14px}.chart h2{font-size:16px;margin:4px 6px 2px}.chart p{margin:0 6px 10px;color:var(--muted);font-size:12px}
.chart svg{width:100%;height:auto;display:block}.wide{grid-column:1/-1}.note{color:var(--muted);font-size:13px;border-left:3px solid #33405f;padding:8px 14px;margin:12px 0}
.footer{margin-top:34px;color:#66738f;font-size:12px;border-top:1px solid var(--line);padding-top:16px}
code{background:#0d1422;border:1px solid var(--line);border-radius:5px;padding:1px 6px;color:#c6d1ea;font-size:12px}
@media(max-width:640px){.charts{grid-template-columns:1fr}.wrap{padding:22px 14px}h1{font-size:24px}}
@media print{body{background:#fff;color:#111}.card{background:#fff;border-color:#ccc}.meta .k,.sub,.chart p,.wl small,.ci{color:#444}.chart svg{max-height:340px}}
</style></head><body><div class="wrap">
'@
    )
    [void]$sb.AppendLine('<h1>Cache Arena <span class="dot">/</span> Clorine vs Caffeine vs Ehcache <span class="badge">JMH 1.37</span></h1>')
    [void]$sb.AppendLine(('<p class="sub">Same workload, keys, payload and JMH configuration as Clorine''s harness &nbsp;' + [char]0x00B7 + ' generated ' + (ConvertTo-HtmlEncoded $Meta.Generated) + '</p>'))

    [void]$sb.AppendLine('<div class="grid meta">')
    $metaCards = @(
        @{ K = 'Java'; V = $Meta.Java }
        @{ K = 'Threads'; V = $Meta.Threads }
        @{ K = 'Libraries'; V = ($available.Name -join ', ') }
        @{ K = 'Workloads'; V = 'memoryRead, diskRead, mix, diskWrite' }
        @{ K = 'Payload'; V = ('{0:N0} B' -f $Meta.PayloadBytes) }
        @{ K = 'Warmup'; V = ('{0} x {1}' -f $Meta.Warmup, $Meta.WarmupTime) }
        @{ K = 'Measurement'; V = ('{0} x {1}' -f $Meta.Iterations, $Meta.MeasurementTime) }
        @{ K = 'Forks'; V = [string]$Meta.Forks }
        @{ K = 'Mode'; V = 'Throughput (ops/s)' }
        @{ K = 'Keys'; V = '2,048 per workload' }
        @{ K = 'Preset'; V = $Meta.Preset }
        @{ K = 'OS / CPU'; V = $Meta.Environment }
    )
    foreach ($card in $metaCards) {
        [void]$sb.AppendLine(('<div class="card"><div class="k">{0}</div><div class="v">{1}</div></div>' -f (ConvertTo-HtmlEncoded $card.K), (ConvertTo-HtmlEncoded ([string]$card.V))))
    }
    [void]$sb.AppendLine('</div>')

    [void]$sb.AppendLine('<div class="legend">')
    foreach ($library in $available) {
        [void]$sb.AppendLine(('<span><i class="swatch" style="background:{0}"></i>{1} <small style="color:#6f7b96">({2})</small></span>' -f $script:libColors[$library.Id], (ConvertTo-HtmlEncoded $library.Name), (ConvertTo-HtmlEncoded $library.Role)))
    }
    [void]$sb.AppendLine('</div>')

    [void]$sb.AppendLine('<div class="tablewrap"><table><thead><tr><th>Workload</th>')
    foreach ($library in $available) {
        [void]$sb.AppendLine(('<th>{0}<br><span style="font-weight:400;text-transform:none;letter-spacing:0">ops/s &plusmn; 99.9% CI</span></th>' -f (ConvertTo-HtmlEncoded $library.Name)))
    }
    [void]$sb.AppendLine('</tr></thead><tbody>')
    foreach ($workload in $script:workloads) {
        $rowScores = @{}
        foreach ($library in $available) {
            $entry = $Results[$library.Id]
            if ($null -ne $entry -and $entry.Scores.ContainsKey($workload.Key)) {
                $rowScores[$library.Id] = [double]$entry.Scores[$workload.Key].Score
            }
        }
        $best = 0.0
        if ($rowScores.Count -gt 0) { $best = ($rowScores.Values | Measure-Object -Maximum).Maximum }
        [void]$sb.AppendLine(('<tr><td class="wl">{0}<small>{1}</small></td>' -f (ConvertTo-HtmlEncoded $workload.Name), (ConvertTo-HtmlEncoded $workload.Description)))
        foreach ($library in $available) {
            if (-not $rowScores.ContainsKey($library.Id)) {
                [void]$sb.AppendLine('<td class="na">N/A<br><span class="ci">no disk tier</span></td>')
                continue
            }
            $score = $Results[$library.Id].Scores[$workload.Key]
            $class = if ($rowScores.Count -gt 1 -and $rowScores[$library.Id] -eq $best) { ' class="best"' } else { '' }
            [void]$sb.AppendLine(('<td{0}>{1}<br><span class="ci">&plusmn; {2} ({3})</span></td>' -f $class, (Format-HtmlFull $score.Score), (Format-HtmlFull $score.Error), (Format-Percent $score.Relative)))
        }
        [void]$sb.AppendLine('</tr>')
    }
    [void]$sb.AppendLine('</tbody></table></div>')

    [void]$sb.AppendLine('<div class="grid charts">')
    foreach ($workload in $script:workloads) {
        [void]$sb.AppendLine('<div class="card chart">')
        [void]$sb.AppendLine(('<h2>{0}</h2><p>{1}</p>' -f (ConvertTo-HtmlEncoded $workload.Name), (ConvertTo-HtmlEncoded $workload.Description)))
        [void]$sb.AppendLine((New-BarChartSvg -Workload $workload -Libraries $available -Results $Results))
        [void]$sb.AppendLine('</div>')
    }
    [void]$sb.AppendLine(('<div class="card chart wide"><h2>Relative throughput</h2><p>Clorine = 100% for each workload. {0} Caffeine is memory-only, so it appears only for memoryRead.</p>' -f [char]0x00B7))
    [void]$sb.AppendLine((New-RelativeChartSvg -Libraries $available -Results $Results))
    [void]$sb.AppendLine('</div></div>')

    [void]$sb.AppendLine('<div class="note">L2 reads may be served from the OS page cache. Disk write waits for each durability barrier, while mix batches write flush barriers; neither Clorine nor Ehcache fsyncs every entry. Caffeine is memory-only and therefore has no faithful disk-backed equivalent. Short runs are smoke tests, not production baselines.</div>')
    [void]$sb.AppendLine('<div class="footer">Generated by Cache Arena Benchmark Studio. All benchmarks ran with JMH 1.37, throughput mode, 2 forks, 3 warmup + 5 measurement iterations of 1 s each, 2,048 distributed keys, and a 1,024-byte payload. Raw JMH JSON and logs sit beside this report.</div>')
    [void]$sb.AppendLine('</div></body></html>')

    $utf8NoBom = New-Object Text.UTF8Encoding($false)
    [IO.File]::WriteAllText($Path, $sb.ToString(), $utf8NoBom)
}

# ---------------------------------------------------------------------------------
# Build reuse
# ---------------------------------------------------------------------------------
function Test-BenchJarBuildId {
    param([string]$Path, [string]$Expected)
    if (-not (Test-Path -LiteralPath $Path -PathType Leaf)) { return $false }
    $zip = $null
    $reader = $null
    try {
        Add-Type -AssemblyName System.IO.Compression.FileSystem -ErrorAction Stop
        $zip = [IO.Compression.ZipFile]::OpenRead($Path)
        $entry = $zip.GetEntry('META-INF/MANIFEST.MF')
        if ($null -eq $entry) { return $false }
        $reader = New-Object IO.StreamReader($entry.Open())
        $manifest = $reader.ReadToEnd()
        $pattern = '(?m)^Cache-Arena-Build-Id:\s*' + [regex]::Escape($Expected) + '\s*$'
        return [regex]::IsMatch($manifest, $pattern)
    } catch {
        return $false
    } finally {
        if ($null -ne $reader) { $reader.Dispose() }
        if ($null -ne $zip) { $zip.Dispose() }
    }
}

function Get-ClorineSource {
    # Returns 'local' when a usable Clorine/ module sits next to this script,
    # 'jitpack' otherwise. Throws when Clorine/ exists but is not usable, so a
    # half-copied folder can never silently benchmark the JitPack artifact.
    $moduleRoot = Join-Path $PSScriptRoot 'Clorine'
    if (-not (Test-Path -LiteralPath $moduleRoot -PathType Container)) { return 'jitpack' }
    $buildFile = Join-Path $moduleRoot 'build.gradle.kts'
    $sourceRoot = Join-Path $moduleRoot 'src/main/java'
    if ((Test-Path -LiteralPath $buildFile -PathType Leaf) -and (Test-Path -LiteralPath $sourceRoot -PathType Container)) {
        return 'local'
    }
    throw ('The Clorine/ folder next to benchmark.ps1 is not a usable Clorine module ' +
        '(expected Clorine/build.gradle.kts and Clorine/src/main/java). ' +
        'Complete the copy from https://github.com/Clorabase/Clorine/tree/main/Clorine, ' +
        'or remove/rename the folder to resolve Clorine from JitPack.')
}

function Get-BuildFingerprint {
    # Returns one stable SHA-256 for all local inputs that can change the JAR.
    # Dependency versions are covered by build.gradle and the ClorineVersion
    # command-line property; downloaded artifacts are intentionally excluded
    # because Gradle owns and verifies that cache.
    $sha = [Security.Cryptography.SHA256]::Create()
    try {
        $clorineSource = Get-ClorineSource
        $inputs = [System.Collections.Generic.List[string]]::new()
        foreach ($name in @('build.gradle', 'settings.gradle', 'gradlew', 'gradlew.bat',
                'gradle/wrapper/gradle-wrapper.jar', 'gradle/wrapper/gradle-wrapper.properties',
                'gradle/gradle-daemon-jvm.properties')) {
            $path = Join-Path $PSScriptRoot $name
            if (Test-Path -LiteralPath $path -PathType Leaf) { $inputs.Add($path) }
        }
        $sourceRoot = Join-Path $PSScriptRoot 'src/main/java'
        if (Test-Path -LiteralPath $sourceRoot -PathType Container) {
            foreach ($file in (Get-ChildItem -LiteralPath $sourceRoot -Recurse -File | Sort-Object FullName)) {
                $inputs.Add($file.FullName)
            }
        }
        if ($clorineSource -eq 'local') {
            foreach ($name in @('Clorine/build.gradle.kts', 'Clorine/settings.gradle', 'Clorine/settings.gradle.kts')) {
                $path = Join-Path $PSScriptRoot $name
                if (Test-Path -LiteralPath $path -PathType Leaf) { $inputs.Add($path) }
            }
            $clorineSourceRoot = Join-Path $PSScriptRoot 'Clorine/src/main/java'
            foreach ($file in (Get-ChildItem -LiteralPath $clorineSourceRoot -Recurse -File | Sort-Object FullName)) {
                $inputs.Add($file.FullName)
            }
        }
        $manifest = New-Object Text.StringBuilder
        [void]$manifest.Append('clorineVersion=' + $ClorineVersion + "`n")
        [void]$manifest.Append('clorineSource=' + $clorineSource + "`n")
        foreach ($path in $inputs) {
            $relative = $path.Substring($PSScriptRoot.Length).TrimStart([char]92, [char]47)
            [void]$manifest.Append('file=' + $relative.Replace([char]92, [char]47) + "`n")
            $fileHash = Get-FileHash -LiteralPath $path -Algorithm SHA256
            [void]$manifest.Append('sha256=' + $fileHash.Hash.ToLowerInvariant() + "`n")
        }
        $bytes = [Text.Encoding]::UTF8.GetBytes($manifest.ToString())
        return (($sha.ComputeHash($bytes) | ForEach-Object { $_.ToString('x2') }) -join '')
    } finally {
        $sha.Dispose()
    }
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
    $benchmarkType = if ($Threads -eq 1) { 'Single threaded' } elseif ($Threads -eq 8) { 'Multi Threaded' } else { 'Custom' }
    $forksLabel = if ($Forks -eq 1) { '1 fork' } else { "$Forks forks" }
    $payloadLabel = '{0:N0} B' -f $PayloadBytes

    Write-IdentityCard -Title 'C A C H E   A R E N A' -Subtitle 'BENCHMARK STUDIO' -Tag 'JMH 1.37' `
        -Architecture ('Clorine vs Caffeine vs Ehcache ' + $script:g.MD + ' throughput comparison')

    if (-not $PSBoundParameters.ContainsKey('Threads') -and (Test-InteractiveConsole)) {
        $Threads = Select-BenchmarkType
        $threadsLabel = if ($Threads -eq 1) { '1 thread' } else { "$Threads threads" }
        $benchmarkType = if ($Threads -eq 1) { 'Single threaded' } else { 'Multi Threaded' }
    }
    if (-not $PSBoundParameters.ContainsKey('Preset') -and (Test-InteractiveConsole)) {
        $Preset = Select-CachePreset
    }
    $presetName = $Preset.Substring(0, 1).ToUpperInvariant() + $Preset.Substring(1)
    $presetCapacities = switch ($Preset) {
        'small' { '2 MiB mem · 128 MiB disk · over-capacity'; break }
        'large' { '256 MiB mem · 1 GiB disk'; break }
        default { '64 MiB mem · 512 MiB disk' }
    }
    $presetDetail = $presetName + ' (' + $presetCapacities + ')'

    $libraryDefs = @(
        [pscustomobject]@{ Id = 'clorine'; Name = 'Clorine'; Role = 'memory + disk'; Available = $true }
        [pscustomobject]@{ Id = 'caffeine'; Name = 'Caffeine'; Role = 'memory only'; Available = $true }
        [pscustomobject]@{ Id = 'ehcache'; Name = 'Ehcache'; Role = 'memory + disk'; Available = $true }
    )

    Write-KeyValue @(
        @{ K = 'Java'; V = $javaVersion }, @{ K = 'Threads'; V = $threadsLabel }, @{ K = 'Forks'; V = $forksLabel }
    )
    $clorineLabel = if ((Get-ClorineSource) -eq 'local') { 'local (Clorine/)' } else { $ClorineVersion + ' (JitPack)' }
    Write-KeyValue @(@{ K = 'Build'; V = $script:expectedBuildId })
    Write-KeyValue @(
        @{ K = 'Benchmark type'; V = $benchmarkType }, @{ K = 'Payload'; V = $payloadLabel }
    )
    Write-KeyValue @(@{ K = 'Preset'; V = ($presetName + ' · ' + $presetCapacities) })
    Write-KeyValue @(
        @{ K = 'Libraries'; V = 'Clorine, Caffeine, Ehcache' }, @{ K = 'Mode'; V = 'throughput' }
    )
    $warmupLabel = if ($Warmup -eq 0) { 'no warmup' } else { "$Warmup warmup $($script:g.Times) $WarmupTime" }
    Write-KeyValue @(@{ K = 'Iterations'; V = "$warmupLabel  $($script:g.MD)  $Iterations measured $($script:g.Times) $MeasurementTime" })
    Write-KeyValue @(@{ K = 'Workloads'; V = 'memoryRead, diskRead, mix 75R/25W, diskWrite' })
    Write-KeyValue @(
        @{ K = 'Clorine'; V = $clorineLabel },
        @{ K = 'Caffeine'; V = '3.1.8' }, @{ K = 'Ehcache'; V = '3.10.8' }
    )
    Write-Ui ''

    if (-not [IO.Path]::IsPathRooted($ResultsDirectory)) { $ResultsDirectory = Join-Path $PSScriptRoot $ResultsDirectory }
    $stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
    $runDirectory = Join-Path $ResultsDirectory ('t' + $Threads + '-' + $Preset + '-' + $stamp)
    $null = New-Item -ItemType Directory -Path $runDirectory -Force
    $script:uiErrorLog = Join-Path $runDirectory ("arena-$stamp-ui-error.log")
    $wrapper = if ($script:onWindows) { 'gradlew.bat' } else { 'gradlew' }
    $benchWrapper = Join-Path $PSScriptRoot $wrapper
    $benchJar = Join-Path $PSScriptRoot ('build/libs/cache-benchmarks-' + $script:expectedBuildId + '.jar')

    # 1. Build only when necessary. Maven artifacts remain in Gradle's normal
    # user-level cache (~/.gradle/caches/modules-2) and compiled classes remain
    # under build/. The fingerprint covers sources and every build input that
    # can change the fat JAR, so an unchanged rerun skips Gradle entirely.
    $totalSteps = 3
    $benchBuildLog = Join-Path $runDirectory ("arena-$stamp-bench-build.log")
    $buildTimer = [Diagnostics.Stopwatch]::StartNew()
    $fingerprint = Get-BuildFingerprint
    $fingerprintPath = Join-Path $PSScriptRoot 'build/cache-arena-inputs.sha256'
    $needsBuild = [bool]$Rebuild
    if (-not (Test-BenchJarBuildId -Path $benchJar -Expected $script:expectedBuildId)) { $needsBuild = $true }
    if (-not (Test-Path -LiteralPath $fingerprintPath -PathType Leaf)) { $needsBuild = $true }
    if (-not $needsBuild) {
        $recorded = (Get-Content -LiteralPath $fingerprintPath -Raw -ErrorAction SilentlyContinue)
        if ($null -eq $recorded -or $recorded.Trim() -ne $fingerprint) { $needsBuild = $true }
    }
    if ($needsBuild) {
        $reason = if ($Rebuild) { 'forced rebuild' } elseif (-not (Test-Path -LiteralPath $benchJar -PathType Leaf)) { 'JAR missing' } else { 'inputs changed' }
        $gradleArgs = @('--console=plain')
        if ($Offline) { $gradleArgs += '--offline' }
        # `clean` removes our own compiled classes/JAR before jmhJar rebuilds.
        # It does NOT remove Gradle's dependency cache or force downloads.
        $gradleTasks = if ($Rebuild) { @('clean', 'jmhJar') } else { @('jmhJar') }
        $gradleArgs += @("-PclorineVersion=$ClorineVersion") + $gradleTasks
        $buildElapsed = Invoke-QuietProcess -FilePath $benchWrapper -Arguments $gradleArgs -LogPath $benchBuildLog `
            -StepIndex 1 -StepTotal $totalSteps -StepTitle 'Build harness' -Library 'Clorine + Caffeine + Ehcache' -Activity 'benchmark / build'
        if (-not (Test-BenchJarBuildId -Path $benchJar -Expected $script:expectedBuildId)) { throw ('Benchmark JAR is missing or does not match build ' + $script:expectedBuildId + ': ' + $benchJar) }
        [IO.File]::WriteAllText($fingerprintPath, $fingerprint + [Environment]::NewLine, (New-Object Text.UTF8Encoding($false)))
        $buildDetail = 'rebuilt (' + $reason + ')'
    } else {
        $buildTimer.Stop()
        $buildElapsed = $buildTimer.Elapsed
        $buildDetail = 'reused existing JAR (no changes)'
    }
    Write-Step -State ok -Index 1 -Total $totalSteps -Title 'Build harness' -Detail $buildDetail -Duration (Format-Elapsed $buildElapsed)

    # 2. Run all three libraries with identical JMH settings.
    $jvmArgs = @('-Xmx1g')
    $commonArgs = @('-wi', "$Warmup", '-i', "$Iterations", '-w', $WarmupTime,
        '-r', $MeasurementTime, '-t', "$Threads", '-f', "$Forks",
        '-p', "payloadBytes=$PayloadBytes", '-p', "cachePreset=$Preset", '-bm', 'thrpt', '-v', 'NORMAL', '-foe', 'true')
    $clorineJson = Join-Path $runDirectory 'clorine.json'
    $clorineLog = Join-Path $runDirectory ("arena-$stamp-clorine-run.log")
    $clorineArgs = $jvmArgs + @('-jar', $benchJar,
        'com\.clorabase\.clorine\.benchmark\.ClorineBenchmark\.(memoryRead|diskRead|mix|diskWrite)') + $commonArgs + @('-rf', 'json', '-rff', $clorineJson)
    $clorineRunTimer = Invoke-QuietProcess -FilePath $java -Arguments $clorineArgs -LogPath $clorineLog `
        -StepIndex 2 -StepTotal $totalSteps -StepTitle 'Measure' -Library 'Clorine' -Activity 'clorine / measure' -Jmh
    if (-not (Test-Path -LiteralPath $clorineJson -PathType Leaf)) { throw 'Clorine JMH finished without a JSON report.' }

    $caffeineJson = Join-Path $runDirectory 'caffeine.json'
    $caffeineLog = Join-Path $runDirectory ("arena-$stamp-caffeine-run.log")
    $caffeineArgs = $jvmArgs + @('-jar', $benchJar, 'com\.clorabase\.clorine\.benchmark\.CaffeineBenchmark') + $commonArgs + @('-rf', 'json', '-rff', $caffeineJson)
    $caffeineRunTimer = Invoke-QuietProcess -FilePath $java -Arguments $caffeineArgs -LogPath $caffeineLog `
        -StepIndex 2 -StepTotal $totalSteps -StepTitle 'Measure' -Library 'Caffeine' -Activity 'caffeine / measure' -Jmh
    if (-not (Test-Path -LiteralPath $caffeineJson -PathType Leaf)) { throw 'Caffeine JMH finished without a JSON report.' }

    $ehcacheJson = Join-Path $runDirectory 'ehcache.json'
    $ehcacheLog = Join-Path $runDirectory ("arena-$stamp-ehcache-run.log")
    $ehcacheArgs = $jvmArgs + @('-jar', $benchJar, 'com\.clorabase\.clorine\.benchmark\.EhcacheBenchmark') + $commonArgs + @('-rf', 'json', '-rff', $ehcacheJson)
    $ehcacheRunTimer = Invoke-QuietProcess -FilePath $java -Arguments $ehcacheArgs -LogPath $ehcacheLog `
        -StepIndex 2 -StepTotal $totalSteps -StepTitle 'Measure' -Library 'Ehcache' -Activity 'ehcache / measure' -Jmh
    if (-not (Test-Path -LiteralPath $ehcacheJson -PathType Leaf)) { throw 'Ehcache JMH finished without a JSON report.' }
    $measureTimer = $clorineRunTimer + $caffeineRunTimer + $ehcacheRunTimer
    Write-Step -State ok -Index 2 -Total $totalSteps -Title 'Measure' -Detail '3 libraries benchmarked' -Duration (Format-Elapsed $measureTimer)

    $Results = @{
        clorine  = [pscustomobject]@{ Scores = (Get-JmhScores -JsonPath $clorineJson) }
        caffeine = [pscustomobject]@{ Scores = (Get-JmhScores -JsonPath $caffeineJson) }
        ehcache  = [pscustomobject]@{ Scores = (Get-JmhScores -JsonPath $ehcacheJson) }
    }

    # 3. Render terminal table and export HTML + CSV.
    $reportTimer = [Diagnostics.Stopwatch]::StartNew()
    Show-ComparisonTable -Libraries $libraryDefs -Results $Results

    $csvPath = Join-Path $runDirectory ("cache-arena-$stamp.csv")
    $csvRows = @()
    foreach ($workload in $script:workloads) {
        foreach ($library in $libraryDefs) {
            $entry = $Results[$library.Id]
            if ($null -ne $entry -and $entry.Scores.ContainsKey($workload.Key)) {
                $score = $entry.Scores[$workload.Key]
                $csvRows += [pscustomobject][ordered]@{
                    Library = $library.Name
                    Workload = $workload.Key
                    Threads = $Threads
                    Preset = $Preset
                    Score = $score.Score.ToString('R', $culture)
                    'Score Error (99.9%)' = $score.Error.ToString('R', $culture)
                    Unit = $score.Unit
                    Forks = $Forks
                    Warmup = "$Warmup x $WarmupTime"
                    Measurement = "$Iterations x $MeasurementTime"
                    'Param: payloadBytes' = $PayloadBytes
                }
            } else {
                $csvRows += [pscustomobject][ordered]@{
                    Library = $library.Name; Workload = $workload.Key; Threads = $Threads; Preset = $Preset
                    Score = 'N/A'; 'Score Error (99.9%)' = 'N/A'; Unit = 'N/A'
                    Forks = $Forks; Warmup = "$Warmup x $WarmupTime"
                    Measurement = "$Iterations x $MeasurementTime"; 'Param: payloadBytes' = $PayloadBytes
                }
            }
        }
    }
    $csvRows | Export-Csv -LiteralPath $csvPath -NoTypeInformation -Encoding UTF8

    $environment = "$([Environment]::OSVersion.Platform) / $([Environment]::ProcessorCount) logical CPUs"
    $Meta = @{
        Java = $javaVersion; Threads = "$threadsLabel ($benchmarkType)"; PayloadBytes = $PayloadBytes
        Warmup = $Warmup; WarmupTime = $WarmupTime; Iterations = $Iterations
        MeasurementTime = $MeasurementTime; Forks = $Forks; Environment = $environment
        Generated = (Get-Date -Format 'yyyy-MM-dd HH:mm:ss'); Preset = $presetDetail
    }
    $htmlPath = Join-Path $runDirectory ("cache-arena-$stamp.html")
    New-HtmlReport -Path $htmlPath -Libraries $libraryDefs -Results $Results -Meta $Meta
    $reportTimer.Stop()
    Write-Step -State ok -Index 3 -Total $totalSteps -Title 'Render report' -Detail 'HTML + SVG + CSV' -Duration (Format-Elapsed $reportTimer.Elapsed)

    Write-Note -Kind warn -Text 'L2 reads may be served from the OS page cache; disk writes are page-cache writes, not per-entry fsync. Caffeine has no disk tier, so its disk cells are N/A.'
    Write-Ui ''
    Write-Rule
    Write-Part ('  ' + $script:g.Check + '  ') $script:col.Ok
    Write-Part 'complete in ' $script:col.Muted
    Write-Part (Format-Elapsed $clock.Elapsed) $script:col.Strong
    Write-Close
    Write-PathList @(
        @{ K = 'html report'; V = (Format-Path $htmlPath) }
        @{ K = 'csv'; V = (Format-Path $csvPath) }
        @{ K = 'clorine json'; V = (Format-Path $clorineJson) }
        @{ K = 'caffeine json'; V = (Format-Path $caffeineJson) }
        @{ K = 'ehcache json'; V = (Format-Path $ehcacheJson) }
    )
    Write-Ui ''

    # Open the report in the default browser on interactive Windows runs.
    if ($script:onWindows -and (Test-InteractiveConsole)) {
        try { Start-Process $htmlPath } catch { }
    }
} catch {
    $exitCode = 1
    Clear-Live
    if ($script:panelOpen) { Write-FrameBottom -Color $script:col.Bad }
    $message = $_.Exception.Message
    $hint = Get-FailureHint $script:lastFailureLog
    Write-Ui ''
    Write-FrameTop -Label 'RUN STOPPED' -Color $script:col.Bad
    # Wrap the full failure rather than clipping a long Java root cause to the
    # panel width. Split-Text also hard-splits long paths and class names.
    $failureLines = @(Split-Text $message ($script:inner - 4))
    for ($i = 0; $i -lt $failureLines.Count; $i++) {
        $lead = if ($i -eq 0) { ' ' + $script:g.Cross + ' ' } else { '   ' }
        Write-PanelLine -Segments @(
            @{ T = $lead; C = $script:col.Bad }
            @{ T = $failureLines[$i]; C = $script:col.Warn }
        ) -Color $script:col.Bad
    }
    if ($hint -and $message.IndexOf($hint, [StringComparison]::Ordinal) -lt 0) {
        foreach ($hintLine in (Split-Text $hint ($script:inner - 4))) {
            Write-PanelLine -Segments @(
                @{ T = ' ' + $script:g.Warning + ' '; C = $script:col.Warn }
                @{ T = $hintLine; C = $script:col.Muted }
            ) -Color $script:col.Bad
        }
    }
    Write-FrameBottom -Color $script:col.Bad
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
    Write-Note -Text 'Check the selected JDK, permissions, network access, and that JitPack is reachable.'
    Write-Ui ''
} finally {
    Clear-Live
    $env:JAVA_HOME = $originalJavaHome
    Pop-Location
    Write-Ui ''
    if (-not $NoPause) { try { $null = Read-Host '  Press ENTER to close' } catch { } }
}
exit $exitCode
