#!/usr/bin/env bash
set -euo pipefail

module_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
shopt -s nullglob
jars=("$module_dir"/target/unified-kernel-*.jar)
if (( ${#jars[@]} != 1 )); then
  echo "Expected one unified-kernel jar under target/ after mvn verify." >&2
  exit 1
fi

scratch="$(mktemp -d)"
trap 'rm -rf -- "$scratch"' EXIT
mvn -B -q -f "$module_dir/pom.xml" \
  org.apache.maven.plugins:maven-dependency-plugin:3.8.1:build-classpath \
  -DincludeScope=runtime -Dmdep.outputFile="$scratch/classpath"

# A fresh working directory and unset overrides force extraction of both libraries from the jar.
cd "$scratch"
jar xf "${jars[0]}" META-INF/LICENSE META-INF/NOTICE
cmp "$module_dir/../LICENSE" META-INF/LICENSE
cmp "$module_dir/../NOTICE" META-INF/NOTICE
unset NATIVE_KERNEL_LIB_PATH NATIVE_KERNEL_HELPERS_LIB_PATH LD_LIBRARY_PATH
cat > CheckPackagedKernel.java <<'JAVA'
import delta.io.unified.NativeMemoryStats;

class CheckPackagedKernel {
    public static void main(String[] args) {
        if (!NativeMemoryStats.trackingEnabled()) {
            throw new AssertionError("The packaged kernel must provide native allocation tracking");
        }
    }
}
JAVA
java -cp "${jars[0]}:$(cat classpath)" CheckPackagedKernel.java
