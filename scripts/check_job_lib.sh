#!/usr/bin/env bash
# The flink-job image's lib/ must hold exactly the base Flink jars plus the job's runtime
# dependencies from the pom (flink/target/lib, written by make job-jar), byte for byte (KTD42).
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
image=dc-streaming-reference-platform-flink-job:local
base=$(sed -n 's/^FROM \(flink:[^ ]*\) AS flink-job$/\1/p' "$repo/Dockerfile")
[ -n "$base" ] || { echo "check_job_lib: no flink-job base image in Dockerfile" >&2; exit 2; }
[ -d "$repo/flink/target/lib" ] || { echo "check_job_lib: run make job-jar first" >&2; exit 2; }

hashes() {  # IMAGE: "sha256  name" for every jar in /opt/flink/lib
  docker run --rm --entrypoint sh "$1" -c 'cd /opt/flink/lib && sha256sum *.jar' | sort -k2
}
expected=$( { hashes "$base"; (cd "$repo/flink/target/lib" && sha256sum ./*.jar | sed 's|  \./|  |'); } | sort -k2)
actual=$(hashes "$image")
if [ "$expected" != "$actual" ]; then
  echo "check_job_lib: $image lib/ differs from the base image plus flink/target/lib; rebuild with make build" >&2
  diff <(printf '%s\n' "$expected") <(printf '%s\n' "$actual") >&2 || true
  exit 1
fi
echo "check_job_lib: $(printf '%s\n' "$actual" | wc -l) jars match ($base + flink/target/lib)"
