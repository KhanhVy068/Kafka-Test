#!/usr/bin/env bash
# Shared by the five management commands. Do not source the secrets file.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
if [[ -z ${STACK_MODE:-} && -z ${DEPLOYMENT_TARGET:-} && ( -f .env.vm || -f .env.azure ) ]]; then
    echo "Select target first with source scripts/select.sh" >&2
    exit 1
fi
py=python
command -v python >/dev/null || py=python3
selection=$("$py" scripts/deployment.py)
mapfile -t values <<< "${selection//$'\r'/}"
target=${values[0]}
project=${values[1]}
env_file=${values[2]}
compose=("${values[@]:3}")
[[ -f "$env_file" ]] || { echo "Missing $env_file" >&2; exit 1; }
export MSYS_NO_PATHCONV=1
unset COMPOSE_PROFILES
command -v timeout >/dev/null || { echo "Install coreutils (timeout)" >&2; exit 1; }
timeout 20 docker info >/dev/null
timeout 20 docker compose version
dc() {
    timeout --kill-after=10s "${LIMIT:-45}" "${compose[@]}" "$@"
}
echo "Project $project | $target | $env_file"
dc config -q
dc --profile "*" config --format json | "$py" scripts/deployment.py validate
apps=(inventory payment notification stock-view)
check() {
    dc exec -T "$1" python -B - "$2" < scripts/check_stack.py
}
wait_stack() {
    local until_time=$((SECONDS+180))
    until check inventory ready; do
        if (( SECONDS >= until_time )); then
            echo "Readiness timeout. Check bash scripts/status.sh" >&2
            return 1
        fi
        sleep 3
    done
}
streams_job() {
    LIMIT=300 dc run --rm --no-deps -T --entrypoint python uc02 -Bu -c "$(cat scripts/setup_stock_view_cdc.py)" "$1"
}
verify_stack() {
    if [[ "$target" != local-single ]]; then streams_job verify || return 1; fi
    check inventory ready || return 1
    local inv view
    inv=$(check inventory inventory) || return 1
    view=$(check stock-view stock_view) || return 1
    check payment payment || return 1
    check notification notification || return 1
    if [[ -z "$inv" || "$inv" != "$view" ]]; then
        echo "P01-P10 mismatch: Inventory=$inv Stock View=$view" >&2
        return 1
    fi
    echo "Inventory = Stock View (id, stock, version): $inv"
}
start_stack() {
    if [[ "$target" != local-single ]]; then
        local deadline=$((SECONDS+90))
        until dc run --rm --no-deps -T --entrypoint python uc02 -B - broker < scripts/check_stack.py; do
            if (( SECONDS >= deadline )); then echo "Check Kafka VM, advertised host and topics" >&2; return 1; fi
            sleep 3
        done
    fi
    if [[ "$target" != local-single ]]; then
        local old_db
        old_db=$(dc ps -q stock-view-postgres)
        LIMIT=240 dc up -d --wait stock-view-postgres inventory-postgres
        if [[ -n "$old_db" && "$old_db" != "$(dc ps -q stock-view-postgres)" && -n "$(dc ps -q stock-view)" ]]; then
            LIMIT=90 dc restart --no-deps stock-view
        fi
        LIMIT=180 dc run --rm --no-deps -T db-init
        dc exec -T stock-view-postgres sh -c 'psql -Xq -U "$POSTGRES_USER" -d "$STOCK_VIEW_DB_NAME"' < docker/init-stock-view-cdc.sql
        streams_job topics
        LIMIT=300 dc up -d --no-deps --wait connect
        LIMIT=240 dc run --rm --no-deps -T cdc-register
        streams_job register < config/stock-view-connector.json
        LIMIT=120 dc up -d --no-deps --no-build cdc-adapter "${apps[@]}"
    else
        LIMIT=720 dc up -d --no-build "${apps[@]}"
    fi
    wait_stack
    if [[ "$target" != local-single ]]; then
        if [[ ${BUILD_STREAMS:-0} == 1 || -z "$(dc images -q inventory-streams)" ]]; then
            LIMIT=1800 dc build inventory-streams
        fi
        LIMIT=300 dc up -d --no-build --wait inventory-streams
        streams_job verify
    fi
}
setup_stack() {
    LIMIT=1200 dc build inventory
    BUILD_STREAMS=1 start_stack
    dc exec -T inventory python -m scripts.seed_demo_products
    local until_time=$((SECONDS+120))
    until verify_stack; do
        if (( SECONDS >= until_time )); then
            echo "Verification timeout" >&2
            return 1
        fi
        sleep 3
    done
    echo "Setup complete: $project"
}
stop_stack() {
    LIMIT=240 dc stop --timeout 30
}
status_stack() {
    dc ps -a
    if [[ "$target" != local-single ]]; then
        dc exec -T connect curl -fsS http://inventory-streams:7070/status || echo "Streams unavailable"
        dc exec -T connect curl -fsS http://connect:8083/connectors/nt132-stock-view/status |
            sed -E 's/"trace"[[:space:]]*:[[:space:]]*".*/"trace":"omitted"/' || echo "Connector unavailable"
    fi
    dc exec -T connect curl -fsS --max-time 10 http://connect:8083/connectors/nt132-inventory/status |
        sed -E 's/"trace"[[:space:]]*:[[:space:]]*".*/"trace":"omitted"/' || echo "Connect unavailable"
    echo
    if [[ "$target" != local-single ]]; then
        dc run --rm --no-deps -T --entrypoint python uc02 -B - broker < scripts/check_stack.py
        dc run --rm --no-deps -T --entrypoint python uc02 -B -c 'from demo.observer import AdminClient, BOOTSTRAP_SERVERS, sample; print(sample(AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})))'
        return
    fi
    dc exec -T broker /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker:9092 --describe --all-groups --state
    dc exec -T broker /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker:9092 --describe --all-groups
}
