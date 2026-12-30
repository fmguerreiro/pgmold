#!/usr/bin/env bash
set -euo pipefail

version=$1
target=postgres:${2:-$version}

for attempt in 1 2 3 4 5; do
  for image in "public.ecr.aws/docker/library/postgres:$version" "postgres:$version"; do
    if docker pull "$image"; then
      if [[ $image != "$target" ]]; then
        docker tag "$image" "$target"
      fi
      exit 0
    fi
  done
  if (( attempt < 5 )); then
    sleep "$((attempt * 10))"
  fi
done

echo "Could not pull postgres:$version from ECR Public or Docker Hub" >&2
exit 1
