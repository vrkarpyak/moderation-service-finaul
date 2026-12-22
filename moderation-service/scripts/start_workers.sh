#!/bin/sh
# Отдельные порты метрик, одна группа потребителей. Остановка по Ctrl+C.
set -eu
pids=""
shutdown() {
    trap - INT TERM EXIT
    for pid in $pids; do kill -TERM "$pid" 2>/dev/null || true; done
    for pid in $pids; do wait "$pid" || true; done
}
trap 'shutdown; exit 0' INT TERM
trap shutdown EXIT
for port in 8001 8003 8004; do
    WORKER_METRICS_PORT="$port" python -m workers.moderation_worker &
    pids="$pids $!"
done
while :; do
    for pid in $pids; do
        if ! kill -0 "$pid" 2>/dev/null; then
            echo "Worker $pid stopped" >&2
            exit 1
        fi
    done
    sleep 1
done
