#!/usr/bin/env bash
set -euo pipefail

smoke=false
keep_services=false

for option in "$@"; do
  case "$option" in
    --smoke) smoke=true ;;
    --keep-services) keep_services=true ;;
    -h|--help)
      echo "Usage: ./scripts/verify.sh [--smoke] [--keep-services]"
      exit 0
      ;;
    *)
      echo "Unknown option: $option" >&2
      exit 2
      ;;
  esac
done

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

if ! command -v docker >/dev/null 2>&1; then
  echo "Docker was not found. Install Docker Desktop or Docker Engine with Compose v2." >&2
  exit 1
fi

if ! docker info >/dev/null 2>&1; then
  echo "Docker is installed but its engine is not running." >&2
  exit 1
fi

if [[ ! -f docker/.env ]]; then
  cp docker/.env.example docker/.env
  echo "Created docker/.env from docker/.env.example. Change its credentials before shared use."
fi

# Use an isolated project and alternate host ports so verification cannot delete
# the normal project's MinIO volume or collide with its default endpoints.
export MINIO_API_PORT="${MINIO_API_PORT:-19000}"
export MINIO_CONSOLE_PORT="${MINIO_CONSOLE_PORT:-19001}"
export SPARK_MASTER_UI_PORT="${SPARK_MASTER_UI_PORT:-18080}"
export SPARK_MASTER_PORT="${SPARK_MASTER_PORT:-17077}"
export SPARK_WORKER_1_UI_PORT="${SPARK_WORKER_1_UI_PORT:-18081}"
export SPARK_WORKER_2_UI_PORT="${SPARK_WORKER_2_UI_PORT:-18082}"

compose=(docker compose --project-name bigdata-verify --env-file docker/.env -f docker/docker-compose.yml)
started=false

cleanup() {
  status=$?
  if [[ "$status" -ne 0 && "$started" == true ]]; then
    "${compose[@]}" logs --no-color || true
  fi
  if [[ "$started" == true && "$keep_services" == false ]]; then
    "${compose[@]}" down --volumes --remove-orphans || true
  fi
  exit "$status"
}
trap cleanup EXIT

wait_for_service() {
  service="$1"
  url="$2"
  for _ in $(seq 1 60); do
    if "${compose[@]}" exec -T "$service" curl -fsS "$url" >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  echo "Timed out waiting for $service ($url)." >&2
  return 1
}

"${compose[@]}" config --quiet
echo "Compose configuration is valid."

if [[ "$smoke" == false ]]; then
  echo "Verification complete. Add --smoke to build images and run all tests."
  exit 0
fi

started=true
"${compose[@]}" up -d --build minio spark-master spark-worker-1
wait_for_service minio http://localhost:9000/minio/health/live
wait_for_service spark-master http://localhost:8080

"${compose[@]}" exec -T spark-master python3 -m unittest discover -s tests -v
"${compose[@]}" exec -T spark-master python3 -m tests.smoke_pipeline --execute --report /tmp/pipeline-smoke.json

echo "All unit tests and the MinIO/Spark smoke pipeline passed."
if [[ "$keep_services" == true ]]; then
  echo "Verification services are still running under project bigdata-verify."
fi
