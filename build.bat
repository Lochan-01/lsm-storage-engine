@echo off
REM Windows version of build.sh: compile + test + package. Needs Java 21+.
cd /d %~dp0
set JUNIT=lib\junit-platform-console-standalone-1.11.4.jar
if exist out rmdir /s /q out
if exist out-test rmdir /s /q out-test
dir /s /b src\main\java\*.java > sources.txt
dir /s /b src\test\java\*.java > tests.txt
echo == compiling ==
javac -d out @sources.txt || exit /b 1
javac -d out-test -cp "out;%JUNIT%" @tests.txt || exit /b 1
del sources.txt tests.txt
echo == testing ==
java -jar %JUNIT% execute --class-path "out;out-test" --scan-class-path --details=tree --disable-banner || exit /b 1
echo == packaging ==
jar --create --file lsm-engine.jar --main-class com.lochan.lsm.Benchmark -C out .
echo Built lsm-engine.jar  -^>  run the benchmark with:  java -jar lsm-engine.jar
