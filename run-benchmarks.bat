@echo off
setlocal

:: Optional argument: benchmark filter (default = all)
:: Examples:
::   run-benchmarks.bat              -> runs all benchmarks
::   run-benchmarks.bat *Basic*      -> runs only BasicBenchmarks
::   run-benchmarks.bat *Stream*     -> runs only StreamBenchmarks
set FILTER=%~1
if "%FILTER%"=="" set FILTER=*

set PROJECT=src\StreamJsonRpcBenchmark\StreamJsonRpcBenchmark.csproj
set DLL=src\StreamJsonRpcBenchmark\bin2\Release\net9.0\StreamJsonRpcBenchmark.dll
set RESULTS=BenchmarkDotNet.Artifacts\results

:: ── Build ────────────────────────────────────────────────────────────────────
echo [1/2] Building in Release mode...
dotnet build %PROJECT% -c Release -q
if errorlevel 1 (
    echo Build failed.
    exit /b 1
)

:: ── Run ──────────────────────────────────────────────────────────────────────
:: --job Short: 1 process launch, proper warmup, ~3 measurement iterations.
:: Fast enough for a test run; produces real (non-cold-start) numbers.
echo [2/2] Running benchmarks (filter: %FILTER%)...
dotnet %DLL% --filter "%FILTER%" --job Short
if errorlevel 1 (
    echo Benchmark run failed.
    exit /b 1
)

:: ── Report ───────────────────────────────────────────────────────────────────
echo.
echo Opening HTML report(s)...
for %%f in (%RESULTS%\*-report.html) do (
    echo   %%f
    start "" "%%f"
)

endlocal
