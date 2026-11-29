#!/usr/bin/env bash
# Прогон пайплайна и проверок за несколько дат.
#
# Использование:
#   bash runner.sh                               # два прогона: 2026-03-05, затем 2026-03-06
#   bash runner.sh 2026-03-05 [2026-03-06 ...]   # прогоны по указанным датам по порядку
#
# Работает и с компьютера (там есть docker - заходим в ubuntu-vm),
# и внутри ubuntu-vm (docker там нет - запускаем run_check.sh напрямую):
#   docker exec ubuntu-vm bash -c 'bash /home/student/study/store_hse/spark_check/runner.sh'
#
# Каждая дата - отдельный полный запуск пайплайна (raw -> staging -> intermediate -> marts).
# Лог общий: checks.log (записи различаются по run_id и load_date).

DATES=("$@")
if [[ ${#DATES[@]} -eq 0 ]]; then
  DATES=(2026-03-05 2026-03-06)
fi

CHECK_DIR=/home/student/study/store_hse/spark_check
LOG_FILE="$CHECK_DIR/checks.log"

run_for_date() {
  local cmd="cd $CHECK_DIR && bash run_check.sh --load-date $1 --log-file $LOG_FILE"
  if command -v docker >/dev/null 2>&1; then
    docker exec ubuntu-vm bash -c "$cmd"
  else
    bash -c "$cmd"
  fi
}

FAILED_DATES=()
for LOAD_DATE in "${DATES[@]}"; do
  echo "=== RUNNER: запуск пайплайна за $LOAD_DATE ==="
  if run_for_date "$LOAD_DATE"; then
    echo "=== RUNNER: $LOAD_DATE - все проверки пройдены ==="
  else
    echo "=== RUNNER: $LOAD_DATE - есть FAIL, см. checks.log ==="
    FAILED_DATES+=("$LOAD_DATE")
  fi
done

if [[ ${#FAILED_DATES[@]} -eq 0 ]]; then
  echo "RUNNER FINISHED: все прогоны (${DATES[*]}) успешно завершены"
  exit 0
else
  echo "RUNNER FINISHED: проблемные прогоны: ${FAILED_DATES[*]}"
  exit 1
fi
