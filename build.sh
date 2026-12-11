#!/usr/bin/env bash
# Compile, test and package without Maven/Gradle. Needs Java 21+.
#   ./build.sh          compile + run all tests + build kvstore.jar
set -e
cd "$(dirname "$0")"
JUNIT=lib/junit-platform-console-standalone-1.11.4.jar
SEP=":"; [[ "$OS" == "Windows_NT" ]] && SEP=";"
rm -rf out out-test && mkdir -p out out-test
echo "== compiling =="
javac -d out $(find src/main/java -name "*.java")
javac -d out-test -cp "out${SEP}${JUNIT}" $(find src/test/java -name "*.java")
echo "== testing =="
java -jar "$JUNIT" execute --class-path "out${SEP}out-test" --scan-class-path --details=tree --disable-banner
echo "== packaging =="
jar --create --file lsm-engine.jar --main-class com.lochan.lsm.Benchmark -C out .
echo "Built lsm-engine.jar"
