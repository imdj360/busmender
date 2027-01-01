# Builds the downloads for Windows: build.ps1 [-Arch x64|arm64]
# x64 has the window and the `busmender` command line. arm64 has only the command line, as Blood's
# window does not compile for it, but Windows on ARM also runs the x64 download.
# Needs Blood, Python 3.9 or later, and Visual Studio 2022 with its C++ tools for that processor,
# Clang, CMake and a Windows SDK.
param(
    [ValidateSet("x64", "arm64")] [string]$Arch = "x64",
    [string]$Python = "python"
)
$ErrorActionPreference = "Stop"

$version = "0.10.0-beta.1"
$proton = "qpid-proton-0.41.1"
$protonHash = "03d9ba7f88c62524c125de8b1aff997313dcddb35e98c5a7927c0844842f9121"
$root = (Resolve-Path "$PSScriptRoot\..\..").Path
$work = if ($env:WORK_DIR) { $env:WORK_DIR } else { "$root\target\packaging" }
$vs = & "${env:ProgramFiles(x86)}\Microsoft Visual Studio\Installer\vswhere.exe" -latest -products * -version "[17,18)" -property installationPath
$cmake = "$vs\Common7\IDE\CommonExtensions\Microsoft\CMake\CMake\bin\cmake.exe"

function Invoke-Tool([string]$Program, [string[]]$Arguments) {
    & $Program @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Program ended with $LASTEXITCODE" }
}

New-Item -ItemType Directory -Force $work | Out-Null
if (-not (Test-Path "$work\$proton")) {
    Invoke-WebRequest "https://archive.apache.org/dist/qpid/proton/0.41.1/$proton.tar.gz" -OutFile "$work\proton.tar.gz" -UseBasicParsing
    if ((Get-FileHash "$work\proton.tar.gz").Hash -ne $protonHash) { throw "the checksum of Proton is wrong" }
    Invoke-Tool "tar.exe" @("-xf", "$work\proton.tar.gz", "-C", $work)
}

$build = "$work\proton-$Arch"
$platform = if ($Arch -eq "arm64") { "ARM64" } else { "x64" }
$pythonPath = (Get-Command $Python).Source
# Blood's linker cannot read objects made for link-time optimisation by Microsoft's compiler.
Invoke-Tool $cmake @("-S", "$work\$proton", "-B", $build, "-G", "Visual Studio 17 2022", "-A", $platform,
    "-DPython_EXECUTABLE=$pythonPath", "-DBUILD_STATIC_LIBS=ON", "-DENABLE_LINKTIME_OPTIMIZATION=OFF",
    "-DBUILD_BINDINGS=", "-DBUILD_TESTING=OFF", "-DBUILD_EXAMPLES=OFF", "-DBUILD_TOOLS=OFF",
    "-DENABLE_FUZZ_TESTING=OFF", "-DENABLE_WARNING_ERROR=OFF", "-DPROACTOR=none", "-DSASL_IMPL=none", "-DSSL_IMPL=schannel")
Invoke-Tool $cmake @("--build", $build, "--config", "Release", "--target", "qpid-proton-core-static", "--", "/m", "/v:m")

$vendor = "$root\sb_client\vendor\windows"
if (Test-Path $vendor) { Remove-Item -Recurse -Force $vendor }
New-Item -ItemType Directory -Force "$vendor\lib", "$vendor\include" | Out-Null
Copy-Item -Recurse "$work\$proton\c\include\proton" "$vendor\include"
Copy-Item -Force "$build\c\include\proton\*" "$vendor\include\proton"
Copy-Item "$build\c\Release\qpid-proton-core-static.lib" "$vendor\lib\qpid-proton-core.lib"

$out = "$work\$Arch\busmender"
if (Test-Path "$work\$Arch") { Remove-Item -Recurse -Force "$work\$Arch" }
New-Item -ItemType Directory -Force "$out\licenses" | Out-Null
# By default, Blood builds for x86-64 processors with AVX2.
if ($Arch -eq "x64") { $env:BLOOD_CPU = "x86-64" }
# In a console of its own, as `blood build` 0.0.30 interrupts the script that it shares one with.
function Build-Program([string]$Entry, [string]$File) {
    $log = "$work\blood-$Arch"
    $blood = Start-Process "blood" -WorkingDirectory $root -WindowStyle Hidden -PassThru `
        -RedirectStandardOutput "$log.out.txt" -RedirectStandardError "$log.err.txt" `
        -ArgumentList "build $Entry --release --target windows-$Arch -o `"$out\$File`""
    $null = $blood.Handle  # Without this, ExitCode stays empty.
    $blood.WaitForExit()
    Get-Content "$log.out.txt", "$log.err.txt"
    if ($blood.ExitCode -ne 0) { throw "blood build $Entry ended with $($blood.ExitCode)" }
}
Build-Program "sb_cli.main" "busmender.exe"
if ($Arch -eq "x64") { Build-Program "sb_app.main" "BusMenderApp.exe" }

# Not every Windows has this file of Microsoft's C++ runtime, and a copy next to the program is enough.
$runtime = Get-ChildItem "$vs\VC\Redist\MSVC\*\$Arch\Microsoft.VC*.CRT\vcruntime140.dll" | Sort-Object FullName | Select-Object -Last 1
if (-not $runtime) { throw "vcruntime140.dll for $Arch is not in $vs\VC\Redist" }
Copy-Item $runtime.FullName $out
Copy-Item "$root\LICENSE" "$out\licenses\busmender.txt"
Copy-Item "$work\$proton\LICENSE.txt" "$out\licenses\qpid-proton.txt"
Copy-Item "$work\$proton\NOTICE.txt" "$out\licenses\qpid-proton-notice.txt"

$zip = "$work\busmender-$version-windows-$Arch.zip"
Compress-Archive -Force -Path $out -DestinationPath $zip
"$((Get-FileHash $zip).Hash.ToLower())  $zip"
