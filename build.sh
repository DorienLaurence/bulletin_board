#!/bin/sh
# Compiles the sources and packages them as bulletinboard.jar (needs a JDK 21).
set -e
cd "$(dirname "$0")"
rm -rf out && mkdir -p out
javac --release 21 -d out $(find src -name '*.java')
jar --create --file bulletinboard.jar --main-class Main -C out .
echo "built bulletinboard.jar"
