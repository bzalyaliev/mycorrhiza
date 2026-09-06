#!/usr/bin/env bash
set -euo pipefail

# Этот скрипт вызывается Gradle из корня проекта. PID берём только от собственных
# дочерних процессов; чужие процессы на занятом порту никогда не останавливаем.
task_java="${LAB_JAVA:-java}"
task_fake_port="${LAB_FAKE_PORT:-18081}"
task_fake_b_port="${LAB_FAKE_B_PORT:-18082}"
task_proxy_port="${LAB_PROXY_PORT:-18080}"
# Эти параметры меняют admission control, сохраняя физические fake-ресурсы
# (по 2 slots) неизменными.
# Для честного сравнения эти значения попадут в /lab/config и manifest каждого run.
task_proxy_slots="${LAB_PROXY_SLOTS:-2}"
task_queue_capacity="${LAB_QUEUE_CAPACITY:-8}"
task_queue_timeout="${LAB_QUEUE_TIMEOUT:-500ms}"
task_fake_pid=''
task_fake_b_pid=''
task_proxy_pid=''

if [[ ! "$task_proxy_slots" =~ ^[12]$ ]] || [[ ! "$task_queue_capacity" =~ ^[0-9]{1,3}$ ]]; then
  printf 'LAB_PROXY_SLOTS must be 1 or 2; LAB_QUEUE_CAPACITY must be an integer 0..128.\n' >&2
  exit 1
fi
if ((10#$task_queue_capacity > 128)); then
  printf 'LAB_QUEUE_CAPACITY must be 0..128.\n' >&2
  exit 1
fi

for task_port in "$task_fake_port" "$task_fake_b_port" "$task_proxy_port"; do
  if [[ ! "$task_port" =~ ^[0-9]+$ ]] || ((10#$task_port < 1 || 10#$task_port > 65535)); then
    printf 'Invalid port: %s\n' "$task_port" >&2
    exit 1
  fi
  # Не перепутать готовность чужого ранее запущенного lab с готовностью нового JVM.
  if curl --noproxy '*' --silent --output /dev/null --max-time 1 "http://127.0.0.1:$task_port/lab/health"; then
    printf 'An HTTP server already uses port %s. Choose LAB_FAKE_PORT/LAB_FAKE_B_PORT/LAB_PROXY_PORT.\n' "$task_port" >&2
    exit 1
  fi
done
if ((10#$task_fake_port == 10#$task_proxy_port || 10#$task_fake_b_port == 10#$task_proxy_port || 10#$task_fake_port == 10#$task_fake_b_port)); then
  printf 'All three ports must be different.\n' >&2
  exit 1
fi

cleanup() {
  trap - EXIT INT TERM
  if [[ -n "$task_proxy_pid" ]]; then kill "$task_proxy_pid" 2>/dev/null || true; fi
  if [[ -n "$task_fake_pid" ]]; then kill "$task_fake_pid" 2>/dev/null || true; fi
  if [[ -n "$task_fake_b_pid" ]]; then kill "$task_fake_b_pid" 2>/dev/null || true; fi
  wait 2>/dev/null || true
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

wait_ready() {
  local task_port="$1" task_pid="$2"
  for ((attempt = 0; attempt < 80; attempt++)); do
    if ! kill -0 "$task_pid" 2>/dev/null; then return 1; fi
    if curl --noproxy '*' --fail --silent --max-time 1 "http://127.0.0.1:$task_port/lab/health" >/dev/null; then return 0; fi
    sleep 0.25
  done
  return 1
}

"$task_java" -jar build/libs/mycorrhiza.jar --spring.profiles.active=fake --server.port="$task_fake_port" \
  --lab.max-concurrent-streams=2 --lab.fake.prefill-delay=200ms --lab.fake.chunk-delay=60ms &
task_fake_pid=$!
wait_ready "$task_fake_port" "$task_fake_pid"

"$task_java" -jar build/libs/mycorrhiza.jar --spring.profiles.active=fake --server.port="$task_fake_b_port" \
  --lab.max-concurrent-streams=2 --lab.fake.prefill-delay=350ms --lab.fake.chunk-delay=90ms &
task_fake_b_pid=$!
wait_ready "$task_fake_b_port" "$task_fake_b_pid"

"$task_java" -jar build/libs/mycorrhiza.jar --spring.profiles.active=proxy --server.port="$task_proxy_port" \
  "--lab.proxy.backends[0].id=fake-a" "--lab.proxy.backends[0].base-url=http://127.0.0.1:$task_fake_port" \
  "--lab.proxy.backends[0].max-concurrent=$task_proxy_slots" "--lab.proxy.backends[0].health-path=/lab/health" \
  "--lab.proxy.backends[1].id=fake-b" "--lab.proxy.backends[1].base-url=http://127.0.0.1:$task_fake_b_port" \
  "--lab.proxy.backends[1].max-concurrent=$task_proxy_slots" "--lab.proxy.backends[1].health-path=/lab/health" \
  "--lab.proxy.queue-capacity=$task_queue_capacity" "--lab.proxy.queue-timeout=$task_queue_timeout" &
task_proxy_pid=$!
wait_ready "$task_proxy_port" "$task_proxy_pid"

printf '\nMycorrhiza started: proxy :%s ; fake-a :%s ; fake-b :%s\n' "$task_proxy_port" "$task_fake_port" "$task_fake_b_port"
printf 'Backend readiness: http://127.0.0.1:%s/lab/backends (wait for UP)\n' "$task_proxy_port"
printf 'In another terminal: ./gradlew --console=plain -q client\nCtrl+C stops all three processes.\n'
# Падение одного fake не гасит proxy: так можно наблюдать failover. Если оба
# backend упали, lab остаётся доступен и явно возвращает 503, а не висит.
while kill -0 "$task_proxy_pid" 2>/dev/null; do sleep 1; done
exit 1
