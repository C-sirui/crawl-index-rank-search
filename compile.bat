@echo off
setlocal

cd /d "%~dp0"

if exist classes rmdir /s /q classes
if exist runtime rmdir /s /q runtime
del /q crawler.jar 2>nul
del /q indexer.jar 2>nul
del /q pagerank.jar 2>nul
del /q job-*.jar 2>nul
del /q __worker*.jar 2>nul

mkdir classes

set "CP=integrated/lib/lucene-analysis-common-10.0.0.jar;integrated/lib/lucene-core-10.0.0.jar"
set "JAR_EXE=jar"
set "JAVAC_EXE=javac"

if exist "C:\Program Files\Java\jdk-21\bin\javac.exe" (
  set "JAVAC_EXE=C:\Program Files\Java\jdk-21\bin\javac.exe"
  set "JAR_EXE=C:\Program Files\Java\jdk-21\bin\jar.exe"
) else (
  where javac >nul 2>nul
  if errorlevel 1 (
    echo javac executable not found. Install JDK 21 and add it to PATH.
    exit /b 1
  )
  where jar >nul 2>nul
  if errorlevel 1 (
    echo jar executable not found. Install JDK 21 and add it to PATH.
    exit /b 1
  )
)

"%JAVAC_EXE%" -encoding UTF-8 -d classes -cp "%CP%" ^
  integrated/src/cis5550/frontend/*.java ^
  integrated/src/cis5550/external/PorterStemmer.java ^
  integrated/src/cis5550/flame/*.java ^
  integrated/src/cis5550/generic/*.java ^
  integrated/src/cis5550/kvs/*.java ^
  integrated/src/cis5550/tools/*.java ^
  integrated/src/cis5550/webserver/*.java ^
  integrated/src/cis5550/test/*.java ^
  integrated/src/cis5550/jobs/*.java

if errorlevel 1 (
  echo Compilation failed
  exit /b 1
)

"%JAR_EXE%" cf pagerank.jar -C classes cis5550/jobs -C classes cis5550/external
"%JAR_EXE%" cf indexer.jar -C classes cis5550/jobs -C classes cis5550/external
"%JAR_EXE%" cf crawler.jar -C classes cis5550/jobs -C classes cis5550/external

if errorlevel 1 (
  echo Jar packaging failed
  exit /b 1
)

echo Compilation complete
endlocal
