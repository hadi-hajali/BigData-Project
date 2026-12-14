$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
Push-Location $projectRoot
try {
    $sbt = Get-Command sbt -ErrorAction SilentlyContinue
    if ($sbt) {
        & sbt 'runMain edu.najah.iot.LocalDemo'
        exit $LASTEXITCODE
    }

    $scalaLib = Join-Path $env:USERPROFILE '.sbt\boot\scala-2.12.21\lib'
    $compiler = Join-Path $scalaLib 'scala-compiler.jar'
    $library = Join-Path $scalaLib 'scala-library.jar'
    $reflect = Join-Path $scalaLib 'scala-reflect.jar'
    foreach ($jar in @($compiler, $library, $reflect)) {
        if (-not (Test-Path -LiteralPath $jar)) {
            throw 'Scala compiler jars were not found. Install sbt or Scala 2.12.21 to run this offline preview.'
        }
    }

    $classes = Join-Path $projectRoot 'target\preview-classes'
    New-Item -ItemType Directory -Force -Path $classes | Out-Null
    $compilerClasspath = "$compiler;$library;$reflect"
    & java '-Dscala.usejavacp=true' '-cp' $compilerClasspath 'scala.tools.nsc.Main' '-deprecation' '-feature' '-unchecked' '-classpath' $library '-d' $classes `
        'src/main/scala/edu/najah/iot/BloomFilter.scala' `
        'src/main/scala/edu/najah/iot/LocalDemo.scala'
    if ($LASTEXITCODE -ne 0) { throw 'Offline preview compilation failed.' }
    & java '-cp' "$classes;$library" 'edu.najah.iot.LocalDemo'
} finally {
    Pop-Location
}
