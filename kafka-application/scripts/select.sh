#!/usr/bin/env bash
# Source from Git Bash or Bash. No dotenv evaluation.
case "${1:-}" in
  local|local-single) target=local-single; project=nt132-kafka-test-4b; file=.env.test4b ;;
  local-cluster) target=local-cluster; project=nt132-kafka-cluster; file=.env.cluster ;;
  distributed)
    if [[ ${3:-} == .env.cluster ]]; then
      target=local-cluster; project=nt132-kafka-cluster; file=.env.cluster
    else
      target=distributed; project=nt132-kafka; file=.env.vm
    fi ;;
  azure) target=azure; project=nt132-kafka-azure; file=.env.azure ;;
  *) echo 'source scripts/select.sh local-single|local-cluster|distributed|azure [project] [env-file]' >&2; return 1 ;;
esac
export DEPLOYMENT_TARGET="$target" COMPOSE_PROJECT_NAME="${2:-$project}" STACK_ENV="${3:-$file}"
if [[ "$target" == local-single ]]; then export STACK_MODE=local; else export STACK_MODE=distributed; fi
unset COMPOSE_PROFILES
export MSYS_NO_PATHCONV=1 PYTHONUTF8=1
echo "$DEPLOYMENT_TARGET | $COMPOSE_PROJECT_NAME | $STACK_ENV"
