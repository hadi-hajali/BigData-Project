$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
Push-Location $projectRoot
try {
    $sbt = Get-Command sbt -ErrorAction SilentlyContinue
    if ($sbt) {
        & sbt 'runMain edu.najah.iot.BloomBenchmark'
        exit $LASTEXITCODE
    }
    $scalaLib = Join-Path $env:USERPROFILE '.sbt\boot\scala-2.12.21\lib'
    $compiler = Join-Path $scalaLib 'scala-compiler.jar'
    $library = Join-Path $scalaLib 'scala-library.jar'
    $reflect = Join-Path $scalaLib 'scala-reflect.jar'
    foreach ($jar in @($compiler, $library, $reflect)) {
        if (-not (Test-Path -LiteralPath $jar)) { throw 'Scala compiler jars were not found. Install sbt or Scala 2.12.21.' }
    }
    $classes = Join-Path $projectRoot 'target\preview-classes'
    New-Item -ItemType Directory -Force -Path $classes | Out-Null
    & java '-Dscala.usejavacp=true' '-cp' "$compiler;$library;$reflect" 'scala.tools.nsc.Main' '-classpath' $library '-d' $classes `
        'src/main/scala/edu/najah/iot/BloomFilter.scala' `
        'src/main/scala/edu/najah/iot/BloomBenchmark.scala'
    if ($LASTEXITCODE -ne 0) { throw 'Benchmark compilation failed.' }
    & java '-cp' "$classes;$library" 'edu.najah.iot.BloomBenchmark'
} finally {
    Pop-Location
}
