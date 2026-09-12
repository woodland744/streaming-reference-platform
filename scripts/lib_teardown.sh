# Sourced by scripts/clean_clone.sh: remove one compose project this run created, and prove it is
# gone. `down` alone leaves a running one-off (`docker compose run -d`, such as the demo's
# producer) and the network it holds, so every container labelled with the project is stopped
# first. The caller runs it as `set +e; ( set -e; teardown_project ... ); rc=$?; set -e`.
teardown_project() {  # teardown_project PROJECT COMPOSE_FILE LOG
  local project=$1 file=$2 log=$3 ids left
  ids=$(docker ps -aq --filter "label=com.docker.compose.project=$project")
  if [ -n "$ids" ]; then
    # shellcheck disable=SC2086
    docker stop -t 10 $ids >> "$log" 2>&1
  fi
  COMPOSE_PROJECT_NAME="$project" docker compose -f "$file" --profile '*' down -v --remove-orphans >> "$log" 2>&1
  left=$(docker ps -aq --filter "label=com.docker.compose.project=$project")
  left+=$(docker network ls -q --filter "label=com.docker.compose.project=$project")
  left+=$(docker volume ls -q --filter "label=com.docker.compose.project=$project")
  if [ -n "$left" ]; then
    echo "teardown: project $project still has containers, networks or volumes" >> "$log"
    return 1
  fi
}
