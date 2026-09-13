#!/usr/bin/env bash
# The flink-job image's lib/ must hold exactly the base Flink jars plus the job's runtime
# dependencies from the pom (flink/target/lib, written by make job-jar), byte for byte (KTD42).
set -euo pipefail
# Command substitutions keep set -e (KTD55); a function called from if, &&, || or ! does not,
# so such calls go through ( set -e; ... ) with the status read outside the condition.
shopt -s inherit_errexit

repo=$(cd "$(dirname "$0")/.." && pwd)
image=dc-streaming-reference-platform-flink-job:local
base=$(sed -n 's/^FROM \(flink:[^ ]*\) AS flink-job$/\1/p' "$repo/Dockerfile")
[ -n "$base" ] || { echo "check_job_lib: no flink-job base image in Dockerfile" >&2; exit 2; }
[ -d "$repo/flink/target/lib" ] || { echo "check_job_lib: run make job-jar first" >&2; exit 2; }

hashes() {  # IMAGE: "sha256  name" for every jar in /opt/flink/lib
  docker run --rm --entrypoint sh "$1" -c 'cd /opt/flink/lib && sha256sum *.jar' | sort -k2
}
base_jars=$(hashes "$base")
job_jars=$(cd "$repo/flink/target/lib" && sha256sum ./*.jar | sed 's|  \./|  |')
expected=$(printf '%s\n' "$base_jars" "$job_jars" | sort -k2)
actual=$(hashes "$image")
if [ "$expected" != "$actual" ]; then
  echo "check_job_lib: $image lib/ differs from the base image plus flink/target/lib; rebuild with make build" >&2
  diff <(printf '%s\n' "$expected") <(printf '%s\n' "$actual") >&2 || true
  exit 1
fi
count=$(printf '%s\n' "$actual" | wc -l)
echo "check_job_lib: $count jars match ($base + flink/target/lib)"
