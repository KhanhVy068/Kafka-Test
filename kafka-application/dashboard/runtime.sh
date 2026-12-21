#!/usr/bin/env bash
# Called from kafka-application, after changing to the repository app directory.
export MSYS_NO_PATHCONV=1 PYTHONUTF8=1
unset COMPOSE_PROFILES
if [[ ( -f .env.vm || -f .env.azure ) && -z ${STACK_MODE:-} && -z ${DEPLOYMENT_TARGET:-} ]]; then
    echo 'Chọn môi trường bằng source scripts/select.sh local hoặc distributed' >&2
    exit 1
fi
source scripts/select.sh "${DEPLOYMENT_TARGET:-${STACK_MODE:-local}}" "${COMPOSE_PROJECT_NAME:-}" "${STACK_ENV:-}"
v=dashboard/backend/.venv
py="$v/bin/python"
[[ ! -f "$v/Scripts/python.exe" ]] || py="$v/Scripts/python.exe"
runner=python
command -v python >/dev/null || runner=python3
DASHBOARD_PORT=$("$runner" scripts/deployment.py port)
DASHBOARD_PORT=${DASHBOARD_PORT%$'\r'}
export DASHBOARD_PORT
