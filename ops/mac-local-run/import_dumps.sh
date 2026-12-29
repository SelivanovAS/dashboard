#!/bin/bash
# =============================================================================
# Court Monitor — разбор очереди ОПЕРАТОРСКИХ ИМПОРТОВ (VPS — основной
# исполнитель с 08.09.2026; Mac — ручной резерв тем же скриптом).
#
# ЗАЧЕМ. Оператор решает проверочный код, вставляет выдачу суда в админку →
# Worker кладёт дамп в KV. До 08.09.2026 он ещё и диспатчил import_cases.yml,
# а этот скрипт лишь дочитывал провалы: суды режут адреса облачных раннеров
# (16.08.2026: страница защиты ГАС с HTTP 200, 0 карточек из 10), и облачный
# импорт заводил НОЛЬ — правила приёма исков банка решаются только по
# карточке, строка теряется целиком. С 08.09.2026 (IMPORT_EXECUTOR="vps" у
# Worker'а) запись сразу ждёт этот скрипт в статусе "queued": та же работа,
# тем же импортёром, по тем же эндпоинтам Worker'а, с тем же отчётом в журнал
# админки (оператор ничего нового не делает). GitHub-путь остаётся аварийным.
# С 09.09.2026 запись берётся не только слотами: ops/vps-run/import_poll.sh
# каждые 5 мин читает флаг «есть новое» и зовёт этот скрипт по клону сразу.
# Кто исполняет — маркер CM_IMPORT_SOURCE (vps ставит ops/vps-run/vps_env.sh;
# без него — mac): им подписываются отчёт, коммиты и тексты ошибок.
#
# КАНАЛОВ ДВА (с 23.08.2026). Второй — точечные пачки «Добавить дела»: они
# умирают от блока ровно так же, а в ССЫЛОЧНОМ режиме (единственный путь для
# капчёвых судов) даже хуже — роль банка решается только по карточке, и без
# неё строка выбрасывается ЦЕЛИКОМ, card-blind записи там не выходит.
# Пачки есть на ЛЮБОЙ территории, поэтому этот скрипт работает и там, где
# капчёвых судов нет вовсе.
#
# ПОТОК (зеркало import_cases.yml и add_cases.yml):
#   GET /admin/import-log  → что облако не смогло обработать (оба канала)
#   GET /import-dump?key=  → сам дамп из KV        (канал дампов)
#   GET /add-case-job?key= → задание пачки из KV   (канал пачек)
#   scripts/import_search_dump.py | scripts/add_cases_targeted.py
#       → ops/stage_data_files.sh → commit + push
#   POST /import-result    → сводка оператору. Пейлоады — ops/import_result_body.jq
#                            и ops/add_case_result_body.jq, ОДНИ файлы с облаком:
#                            копия счётчиков разъехалась бы молча.
#
# ЗАПУСК (обычно — из parse_all.sh следом за парсингом территории):
#   bash ops/mac-local-run/import_dumps.sh [путь-к-клону]
#   bash ops/mac-local-run/import_dumps.sh [клон] --dry-run   # ничего не пишем
#   bash ops/mac-local-run/import_dumps.sh [клон] --check     # только диагностика
#   bash ops/mac-local-run/import_dumps.sh [клон] --file дамп.html --court домен
#        [--delo-id 2800001 --section cassation]
#
# Последняя форма — для дампа, которого в KV уже нет (TTL 24 ч) или который
# прислали файлом: Worker не участвует вовсе.
#
# НАСТРОЙКА МАШИНЫ: ~/.config/court-monitor/worker.<регион> (chmod 600), три
# строки — url=, owner_secret=, push_secret=. Нет файла → работает только
# --file: очередь без адреса Worker'а не забрать.
# =============================================================================
set -u

# ── Общий слой сети Сбера (преflight, маршруты, ssh-адрес, Telegram) ─────────
. "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib_sber_net.sh"

# ── Аргументы ────────────────────────────────────────────────────────────────
CHECK_ONLY=0
DRY_RUN=0
ANYWHERE=0
FILE_ARG=""
COURT_ARG=""
DELO_ID_ARG=""
SECTION_ARG=""
REPO_ARG=""
while [ $# -gt 0 ]; do
  case "$1" in
    --check)   CHECK_ONLY=1 ;;
    --dry-run) DRY_RUN=1 ;;
    # Проверка вне офиса: не требовать шлюз Сбера, но суды всё равно обязаны
    # ответить по-настоящему. Домашний провайдер РФ суды пускает, корпоративный
    # VPN — нет; проба решает. Ежедневный запуск ключа не получает: из офиса
    # ходим через шлюз, а тихий пропуск дома остаётся тихим.
    --anywhere) ANYWHERE=1 ;;
    --file)    shift; FILE_ARG="${1:-}" ;;
    --court)   shift; COURT_ARG="${1:-}" ;;
    --delo-id) shift; DELO_ID_ARG="${1:-}" ;;
    --section) shift; SECTION_ARG="${1:-}" ;;
    -*)        echo "неизвестный ключ: $1" >&2; exit 2 ;;
    # ПЕРВЫЙ позиционный побеждает: parse_all.sh передаёт путь клона первым
    # аргументом и добавляет свои «$@» следом (см. тот же приём в
    # parse_and_push.sh — иначе случайный путь перекрыл бы клон итерации).
    *)         [ -n "$REPO_ARG" ] || REPO_ARG="$1" ;;
  esac
  shift
done

REPO="${REPO_ARG:-${CM_REPO:-/Users/aleksandrselivanov/dashboard}}"
PYTHON="/usr/bin/python3"
LOG_DIR="$REPO/ops/mac-local-run"
LOG="$LOG_DIR/import_dumps.log"
# ── Ротация лога по дням ─────────────────────────────────────────────────────
# Лог писался ОДНИМ файлом с 3 июля: разбор «что было сегодня» каждый раз
# требовал скрипта по маркеру «Старт», а файл рос без предела. Дата файла не
# сегодняшняя → уносим в <имя>-ГГГГММДД.log, старше CM_LOG_KEEP_DAYS удаляем.
CM_LOG_KEEP_DAYS="${CM_LOG_KEEP_DAYS:-14}"
cm_rotate_log() {  # $1 = путь к логу
  local log="$1" day
  [ -f "$log" ] || return 0
  day=$(date -r "$log" +%Y%m%d 2>/dev/null) || return 0
  [ "$day" = "$(date +%Y%m%d)" ] && return 0
  mv "$log" "${log%.log}-$day.log" 2>/dev/null || return 0
  find "$(dirname "$log")" -name "$(basename "${log%.log}")-*.log" \
       -mtime "+$CM_LOG_KEEP_DAYS" -delete 2>/dev/null || true
}
cm_rotate_log "$LOG"
# Лок ОБЩИЙ с parse_and_push.sh: импорт и парсинг одного клона пишут в один
# индекс git — параллельный запуск дал бы «index.lock» и потерянный коммит.
LOCK="$LOG_DIR/.run.lock"
CONF_DIR="$HOME/.config/court-monitor"
# workers.dev режет дефолтный UA некоторых клиентов (ошибка 1010 → 403 до
# Worker'а; инцидент живого лога 13–16.07.2026) — представляемся явно.
# Кто исполняет: "vps" (боевой, ставит vps_env.sh) или "mac" (ручной резерв).
# Маркер едет в отчёт Worker'у (белый список там же), в user.name и сообщения
# коммитов, в тексты ошибок — оператор видит, кто взял запись.
SRC="${CM_IMPORT_SOURCE:-mac}"
case "$SRC" in vps) SRC_LABEL="VPS" ;; *) SRC_LABEL="Mac" ;; esac
UA="court-monitor-import-$SRC/1.0"
# Столько живёт дамп/задание в KV — старше не забрать. Зеркало IMPORT_DUMP_TTL
# в worker.js (72 ч с 08.09.2026: слоты будних дней, пятничная вставка после
# 20:00 иначе не доживала бы до понедельника).
DUMP_TTL=259200
STARTED_GRACE=900       # ДАМП «идёт» моложе 15 мин — облачный джоб ещё жив
# У ПАЧЕК грейс свой и вчетверо больше: add_cases.yml стоит на
# timeout-minutes: 45 (до 20 номеров × все открытые суды с вежливой паузой),
# и дамповые 15 мин пустили бы Mac писать в те же файлы посреди живого
# облачного джоба. Плюс запись может простоять в "dispatched" всё время
# очереди cases-data-write — у группы GitHub живёт один pending.
CASE_STARTED_GRACE=3000

# ── Утилиты ──────────────────────────────────────────────────────────────────
ts()  { date '+%Y-%m-%d %H:%M:%S'; }
# Запуск руками (терминал) — дублируем строку на экран: юрист смотрит на неё,
# а не в лог-файл. Из-под launchd stdout не терминал, и лог остаётся тихим.
log() {
  echo "$(ts) $*" >>"$LOG"
  if [ -t 1 ]; then echo "$*"; fi
  return 0
}
notify() {
  /usr/bin/osascript -e "display notification \"$1\" with title \"Импорт дампов\"" >/dev/null 2>&1 || true
}
alert_telegram() { cm_alert_telegram "$CONF_DIR" "Импорт дампов ($(basename "$REPO"))" "$1"; }
die() {
  log "ERROR: $1"; notify "Ошибка: $1"; alert_telegram "$1"
  exit 1
}

mkdir -p "$LOG_DIR"
RUN_LOCK_TOOL="$REPO/ops/mac-local-run/run_lock.py"
"$PYTHON" "$RUN_LOCK_TOOL" acquire "$LOCK" "$$" >>"$LOG" 2>&1
LOCK_RC=$?
if [ "$LOCK_RC" -eq 1 ]; then
  log "Занято другим прогоном ($LOCK) — выход"
  exit 0
elif [ "$LOCK_RC" -ne 0 ]; then
  die "не удалось захватить/recover lock, rc=$LOCK_RC"
fi
release_run_lock() { "$PYTHON" "$RUN_LOCK_TOOL" release "$LOCK" "$$" >/dev/null 2>&1 || true; }
trap 'release_run_lock' EXIT
TMP_DIR=$(mktemp -d) || exit 1
# mktemp -d даёт каталог с правами 700 — секретов в argv нет, и конфиги curl
# внутри него недоступны другим пользователям машины.
trap 'rm -rf "$TMP_DIR"; release_run_lock' EXIT

if [ -f "$LOG" ] && [ "$(wc -l < "$LOG")" -gt 4000 ]; then
  tail -n 2000 "$LOG" > "$LOG.tmp" && mv "$LOG.tmp" "$LOG"
fi

log "=================================================================="
log "Старт import_dumps (pid $$)$([ "$DRY_RUN" = "1" ] && echo " · DRY-RUN")"

cd "$REPO" || die "нет каталога $REPO"
REGIONAL_STORE=0
unset CM_WRIT_REGION
if [ -e .regional-storage.json ] || [ -L .regional-storage.json ]; then
  "$PYTHON" ops/vps-run/regional_store.py check >>"$LOG" 2>&1 || die "ошибка паспорта хранилища"
  REGIONAL_STORE=1
  CM_WRIT_REGION=$(cat REGION) || die "не удалось определить территорию"
  export CM_WRIT_REGION
  if [ -e "$LOG_DIR/.runtime/regional-release" ] || [ -e "$LOG_DIR/.runtime/parse_txn.json" ] || [ -e "$LOG_DIR/.runtime/delivery_txn.json" ]; then
    log "Импорт отложен до восстановления незавершённой записи"
    exit 0
  fi
fi
command -v jq >/dev/null 2>&1 || die "нужен jq (brew install jq) — им разбираются журнал и отчёт"

# ── Территория: есть ли тут вообще капчёвые суды ─────────────────────────────
# Дампы существуют только там, где поиск закрыт проверочным кодом (Свердловская
# обл.) — на ХМАО их не бывает.
# ⚠️ Но выходить из-за этого НЕЛЬЗЯ (23.08.2026): в очереди теперь второй канал
# — точечные пачки из админки, а их вкладка открыта ОБЕИМ ролям на ЛЮБОЙ
# территории. Прежний ранний выход оставил бы ХМАО вовсе без локальной дочитки.
# Тишину, ради которой он и стоял («не пугать юриста нехваткой настроек»),
# держит гейт Worker-конфига ниже: нет worker.<регион> — тихий выход.
REGION_CODE=$(cm_region_code "$PYTHON")
[ -n "$REGION_CODE" ] || die "не смог определить регион клона $REPO"
# Считаем ОБЕ инстанции: с 25.08.2026 проверочный код бывает и на апелляции
# (Свердловский облсуд), а территория, где закрыта только она, иначе выглядела
# бы «без капчёвых судов» и молча перестала бы ждать дампы.
GATED=$("$PYTHON" -c 'import sys; sys.path.insert(0, "scripts");
from court_monitor.regions import get_region
r = get_region()
print(sum(1 for c in list(r.first_instance_courts) + list(r.appeal_courts) + list(r.presidium_courts)
         if c.search_gated))' 2>/dev/null)
if [ "${GATED:-0}" = "0" ]; then
  log "Территория $REGION_CODE: капчёвых судов нет — дампов не ждём, только пачки"
fi

# ── Worker: адрес и секреты (общий парсер cm_worker_conf — как у пульта) ─────
WORKER_CONF="$CONF_DIR/worker.$REGION_CODE"
WORKER_URL=""; OWNER_SECRET=""; PUSH_SECRET=""
if CONF_LINES=$(cm_worker_conf "$CONF_DIR" "$REGION_CODE"); then
  WORKER_URL=$(echo "$CONF_LINES" | sed -n 1p)
  OWNER_SECRET=$(echo "$CONF_LINES" | sed -n 2p)
  PUSH_SECRET=$(echo "$CONF_LINES" | sed -n 3p)
  # push_secret НЕОБЯЗАТЕЛЕН: Worker принимает и владельческий секрет
  # (importChannelAuthOk). PUSH_SECRET на машине юриста взять неоткуда — он
  # write-only и в Cloudflare, и в GitHub secrets, — а owner_secret у юриста
  # есть всегда: им он открывает админку.
  case "$PUSH_SECRET" in ""|*…*) PUSH_SECRET="$OWNER_SECRET" ;; esac
fi

# Секреты — через конфиг curl (`-K файл`), а не аргументами командной строки:
# в argv их видит любой `ps` на машине.
#
# ⚠️ КАЖДЫЙ запрос идёт с `--compressed`. Без него Worker отдаёт ответ
# ОБРЕЗАННЫМ: замер 16.08.2026 — журнал импортов пришёл 17 757 байт вместо
# 194 710 и оборвался посреди строки. jq на таком молчал (ошибка уходила в
# /dev/null), очередь выглядела пустой при пяти необработанных дампах, а на
# самом дампе это дало бы ЧАСТИЧНЫЙ импорт — половину дел из выдачи.
CURL_CFG="$TMP_DIR/curl.cfg"
worker_cfg() {  # $1 = путь+query — пишет конфиг curl (адрес + авторизация)
  {
    printf 'header = "Authorization: Bearer %s"\n' "$PUSH_SECRET"
    printf 'url = "%s%s"\n' "$WORKER_URL" "$1"
  } > "$CURL_CFG"
}
# Журнал импортов: секрет в query — как у самой админки, поэтому URL уходит
# через конфиг curl, а не argv.
journal_cfg() {
  printf 'url = "%s/admin/import-log?secret=%s&logonly=1&include_queue=1&queue_only=1"\n' \
    "$WORKER_URL" "$OWNER_SECRET" > "$CURL_CFG"
}

fetch_import_journal() {
  journal_cfg
  curl -f -s --compressed --retry 2 --retry-delay 1 -m 30 -A "$UA" \
    -K "$CURL_CFG" -o "$TMP_DIR/log.json" "$@"
}

# Каким секретом ходить в канал импорта. Пустой uuid: авторизация проверяется
# ДО поиска ключа, поэтому 404 значит «секрет подошёл, дампа с таким ключом
# нет», а 401 — «не подошёл». Один дешёвый запрос за прогон.
# ⚠️ Настоящий PUSH_SECRET на машине юриста взять неоткуда (write-only и в
# Cloudflare, и в GitHub), и в файле у него легко окажется чужой токен — так и
# случилось 16.08.2026 с progress_token. Поэтому не требуем его, а проверяем:
# не подошёл — молча переходим на владельческий, который Worker тоже принимает.
AUTH_KIND=""
resolve_worker_auth() {
  local code
  worker_cfg "/import-dump?key=import:dump:00000000-0000-0000-0000-000000000000"
  code=$(curl -s --compressed -o /dev/null -w "%{http_code}" -m 30 -A "$UA" -K "$CURL_CFG" 2>/dev/null)
  if [ "$code" != "401" ]; then AUTH_KIND="push_secret"; return 0; fi
  if [ -n "$OWNER_SECRET" ] && [ "$PUSH_SECRET" != "$OWNER_SECRET" ]; then
    PUSH_SECRET="$OWNER_SECRET"
    worker_cfg "/import-dump?key=import:dump:00000000-0000-0000-0000-000000000000"
    code=$(curl -s --compressed -o /dev/null -w "%{http_code}" -m 30 -A "$UA" -K "$CURL_CFG" 2>/dev/null)
    if [ "$code" != "401" ]; then AUTH_KIND="owner_secret"; return 0; fi
  fi
  AUTH_KIND=""
  return 1
}

# ── Преflight: сеть Сбера, маршруты, живой суд ───────────────────────────────
# Импортёр ходит в суд за карточками (без них иск банка не заводится вовсе),
# поэтому проверки те же, что у парсинга.
sber_preflight() {  # 0 — можно идти в суды
  if cm_in_sber_network; then
    log "Сеть Сбера подтверждена (шлюз $CM_SBER_GATEWAY)"
    if [ "${CM_COURT_ROUTES_READY:-0}" = "1" ]; then
      log "Маршруты территорий уже подготовлены общим драйвером"
    else
      cm_setup_court_routes "$PYTHON" log \
        || die "не удалось получить домены судов из реестра региона — маршруты не построить"
    fi
  elif [ "$ANYWHERE" = "1" ]; then
    # Маршруты офиса, оставшиеся в таблице, вне сети Сбера ведут в никуда —
    # суды перестали бы открываться вообще, а выглядело бы это как блок.
    log "Не в сети Сбера, но задан --anywhere: маршруты не строим, спрашиваем суд напрямую"
    if [ "${CM_COURT_ROUTES_READY:-0}" = "1" ]; then
      log "Маршруты территорий уже подготовлены общим драйвером"
    else
      cm_clear_court_routes "$PYTHON" log
    fi
  else
    return 1
  fi
  # Коды: 0 — идём, 1 — мы не там (тихий пропуск), 2 — суды не отвечают.
  # Три состояния, а не два: «мы дома» — это не ошибка и алерта не стоит, а
  # «мы в офисе, но суды молчат» — проблема, о которой решает вызыватель.
  # Причина остаётся в PREFLIGHT_ERR (в --check — строка отчёта, в боевом
  # пути — текст алерта). Проба мульти-хост (20.08.2026,
  # cm_any_court_reachable): sudrf «мигает» пер-хостово, и одиночный хост
  # давал ложный отказ на весь импорт. С 25.08 проверяем реальные страницы
  # поиска/карточки, поэтому stdout — уже сводка, а не имя одного суда.
  if PROBE_HOST=$(cm_any_court_reachable "$PYTHON"); then
    log "Сетевая проба пройдена: $PROBE_HOST"
    return 0
  fi
  PREFLIGHT_ERR="$PROBE_HOST"
  return 2
}

# ── --check: отчёт по пунктам, ничего не меняем ──────────────────────────────
# Каждый пункт проверяется ОТДЕЛЬНО и не отменяет остальные: настройки Worker'а
# юрист заводит дома, а суды доступны только из офиса — требовать всё сразу
# значило бы «проверить нельзя никогда».
if [ "$CHECK_ONLY" = "1" ]; then
  log "Проверка: клон $REPO · территория $REGION_CODE · капчёвых судов $GATED"
  PREFLIGHT_ERR=""
  sber_preflight; PRE_RC=$?
  case "$PRE_RC" in
    0) log "✓ суды отвечают — карточки читать можно" ;;
    1) log "— сеть Сбера: НЕТ (шлюз $CM_SBER_GATEWAY среди маршрутов не найден)"
       log "  проверяйте из офиса; либо выключите VPN и добавьте ключ --anywhere" ;;
    *) log "✗ суды не отвечают: ${PREFLIGHT_ERR:-без диагноза}"
       log "  это и есть блок — карточки не прочитаются, дела не заведутся" ;;
  esac
  if [ ! -f "$WORKER_CONF" ]; then
    log "✗ настройки Worker'а: нет файла $WORKER_CONF (см. README)"
  elif [ -z "$WORKER_URL" ] || [ -z "$OWNER_SECRET" ] \
       || case "$OWNER_SECRET" in *…*) true ;; *) false ;; esac; then
    log "✗ настройки Worker'а: в $WORKER_CONF пусто или остались «…» —"
    log "  впишите настоящие url и owner_secret (push_secret не обязателен)"
  else
    if code=$(fetch_import_journal -w '%{http_code}' 2>/dev/null); then
      log "✓ журнал импортов читается (owner_secret подходит)"
    else
      case "$code" in
      401) log "✗ owner_secret не подходит — Worker ответил 401" ;;
      *)   log "✗ журнал импортов: ответ не получен полностью (HTTP $code)" ;;
      esac
    fi
    if resolve_worker_auth; then
      if [ "$AUTH_KIND" = "push_secret" ]; then
        log "✓ доступ к заданиям: подходит push_secret"
      else
        log "✓ доступ к заданиям: идём владельческим секретом"
        log "  (push_secret в файле не подошёл — это нормально, он не нужен)"
      fi
    else
      log "✗ доступ к заданиям: Worker не принял ни один секрет (401)"
    fi
    if [ -n "$AUTH_KIND" ] && [ -s "$TMP_DIR/log.json" ]; then
      # Разбор отделён от подсчёта: битый ответ обязан быть виден. Раньше
      # ошибка jq уходила в /dev/null, и обрезанный журнал показывал «0».
      if queue=$(jq -r --argjson now "$(date +%s)" --argjson ttl "$DUMP_TTL" \
                    --argjson grace "$STARTED_GRACE" \
                    --argjson cgrace "$CASE_STARTED_GRACE" \
                    -f "$REPO/ops/mac-local-run/import_queue.jq" \
                    "$TMP_DIR/log.json" 2>/dev/null); then
        # Каналы называем по отдельности: «5 в очереди» не отвечает на вопрос
        # оператора «мой дамп подхватят?» — у пачек своя цена и свой грейс.
        n_all=$(printf '%s' "$queue" | grep -c . || true)
        n_case=$(printf '%s' "$queue" | grep -c '^case' || true)
        log "  резерв забрал бы прямо сейчас: $n_all (из них точечных пачек: $n_case)"
      else
        log "  ✗ журнал пришёл битым — импорт бы не пошёл (ответ Worker'а не разобрался)"
      fi
    fi
  fi
  log "Проверка закончена: ничего не менялось"
  exit 0
fi

# ── Боевой путь ──────────────────────────────────────────────────────────────
# Порядок с 20.08.2026: СНАЧАЛА очередь, ПОТОМ суды. Cloudflare доступен из
# любой сети (на sudrf он не ходит), а сетевая проба судов при пустой очереди
# только шумела: 20.08 четыре слота подряд алертили «oblsud--svd не отвечает»,
# хотя импортировать было нечего. Пустая очередь = тихий выход без единого
# запроса к судам. KV-бюджет: +1-2 ЧТЕНИЯ на слот при недоступных судах
# (лимит чтений 100k/день; инцидент 17.07.2026 был про ЗАПИСИ — их не
# добавилось).

# Сеть/маршруты/реальные страницы судов + окружение территории + свежий git — общий хвост
# обоих режимов, зовётся когда работа ТОЧНО есть. $1 = "manual" (--file: юрист
# смотрит на экран — кричим сразу) или "queued", $2 = размер очереди (агент:
# слоты дампов идут до 20:00 и добьют сами — лог + уведомление, алерт не чаще
# раза в день, маркер .alerted-dumps-ДАТА рядом с логами).
courts_gate() {
  local mode="$1" queued="${2:-?}" marker
  PREFLIGHT_ERR=""
  sber_preflight; PRE_RC=$?
  if [ "$PRE_RC" = "1" ]; then
    log "Пропуск: шлюз $CM_SBER_GATEWAY не найден среди default-маршрутов (не в сети Сбера)"
    exit 0
  elif [ "$PRE_RC" != "0" ]; then
    if [ "$mode" = "manual" ]; then
      # Ручной запуск: юрист смотрит — кричим сразу, как раньше.
      die "суды не отвечают: ${PREFLIGHT_ERR:-без диагноза} — импорт пропущен"
    fi
    log "Суды не отвечают: ${PREFLIGHT_ERR:-без диагноза} — очередь ($queued) подождёт следующего слота"
    notify "Дампы ($queued) ждут: суды не отвечают"
    marker="$LOG_DIR/.alerted-dumps-$(date +%Y%m%d)"
    if [ ! -f "$marker" ]; then
      rm -f "$LOG_DIR"/.alerted-dumps-* 2>/dev/null
      : > "$marker"
      alert_telegram "дампы ($queued шт.) ждут, а суды не отвечают — резерв повторит следующим слотом (алерт один в день)"
    fi
    exit 1
  fi

  # BANK_TRACK и кэпы в облаке живут Actions Variables — без файла территории
  # импорт пошёл бы с дефолтами кода, то есть иначе, чем в облаке.
  cm_load_territory_env "$PYTHON" "$CONF_DIR" log
  # Операторский импорт: ретраи полезны — запросов мало, повтор дороже
  # (боевой дефолт FETCH_MAX_RETRIES=1). Зеркало import_cases.yml.
  export COURT_REQUEST_COORD_DIR="${COURT_REQUEST_COORD_DIR:-/tmp/court-monitor-http-$(id -u)}"
  export FETCH_MAX_RETRIES="${FETCH_MAX_RETRIES:-3}"
  # Предохранитель под размер ДАМПА, а не боевого прогона — те же значения, что
  # у облака (env в import_cases.yml, страж test_breaker_settings_match_cloud):
  # дефолты кода (3 отказа, проба каждые 30 пропущенных) считаны на обход сотен
  # карточек, а в дампе на 25 строк «каждые 30» означает «никогда», и мигающий
  # суд не восстановится внутри импорта. 16.08.2026 это стоило дампа
  # Верх-Исетского: три отказа подряд сняли суд с обхода, 12 исков банка не
  # запрашивались вовсе.
  export CARD_BREAKER_MODE="${CARD_BREAKER_MODE:-count}"
  export CARD_BREAKER_THRESHOLD="${CARD_BREAKER_THRESHOLD:-5}"
  export CARD_BREAKER_PROBE_EVERY="${CARD_BREAKER_PROBE_EVERY:-3}"

  if [ "$REGIONAL_STORE" = 1 ]; then return 0; fi
  GIT_URL=$(cm_git_ssh_url) || die "не смог вывести ssh-адрес из origin ($GIT_URL)"
  export GIT_SSH_COMMAND="$(cm_git_ssh_command)"

  if ! git pull --rebase --autostash "$GIT_URL" main >>"$LOG" 2>&1; then
    die "git pull --rebase не удался (см. лог)"
  fi
}

# Финальные отчёты переживают обрыв HTTP и следующий запуск очереди.
# Сводка после неудачного push подтверждается только после публикации данных.
RESULT_OUTBOX="$LOG_DIR/.runtime/import_results"
post_result_file() {
  worker_cfg "/import-result"
  curl -f -s --compressed -m 20 --retry 2 --retry-delay 1 -A "$UA" -X POST -K "$CURL_CFG" \
    -H "Content-Type: application/json" --data @"$1" -o /dev/null
}
post_body() {
  local receipt="" attempt_id status pending
  attempt_id=$(jq -r '.attempt_id // empty' "$1")
  status=$(jq -r '.status // empty' "$1")
  pending=$(jq -r '.publication_pending // false' "$1")
  if [ -n "$attempt_id" ] && [ "$status" != "started" ]; then
    mkdir -p "$RESULT_OUTBOX" && chmod 700 "$RESULT_OUTBOX" || return 1
    receipt="$RESULT_OUTBOX/$attempt_id.json"
    cp "$1" "$receipt.tmp" && mv "$receipt.tmp" "$receipt" || return 1
  fi
  if post_result_file "$1"; then
    [ -z "$receipt" ] || [ "$pending" = "true" ] || rm -f "$receipt"
  else
    log "  отчёт не подтверждён сервером — сохранён для повторной отправки"
    return 1
  fi
}
flush_result_outbox() {
  local receipt pending
  [ "$DRY_RUN" != "1" ] && [ -d "$RESULT_OUTBOX" ] || return 0
  for receipt in "$RESULT_OUTBOX"/*.json; do
    [ -f "$receipt" ] || continue
    pending=$(jq -r '.publication_pending // false' "$receipt")
    if [ "$pending" = "true" ]; then
      [ "${1:-}" = "published" ] || continue
      jq '.status="done" | .publication_pending=false | del(.error)' "$receipt" > "$receipt.tmp" \
        && mv "$receipt.tmp" "$receipt" || continue
    fi
    if post_result_file "$receipt"; then rm -f "$receipt"; fi
  done
}
# Имя ключа в теле отчёта решает КАНАЛ: у дампов dump_key, у точечных пачек
# job_key. Worker принимает оба и по нему же различает канал
# (handleImportResult, worker.js) — путать нельзя, иначе запись журнала не
# найдётся и отчёт молча пропадёт (Worker ответит 404, а мы игнорируем код).
key_field() {  # $1 = ключ (import:dump:… | import:case:…)
  case "$1" in
    import:case:*|import:writ:*) echo "job_key" ;;
    *)             echo "dump_key" ;;
  esac
}
new_attempt() {
  IMPORT_ATTEMPT_ID=$("$PYTHON" -c 'import uuid; print(uuid.uuid4())') || return 1
  IMPORT_ATTEMPT_STARTED_AT=$(date -u '+%Y-%m-%dT%H:%M:%SZ')
  export IMPORT_ATTEMPT_ID IMPORT_ATTEMPT_STARTED_AT
}
post_status() {  # $1 = ключ, $2 = статус
  # DRY-RUN не трогает журнал оператора вовсе: иначе холостая проверка
  # перевела бы запись в «идёт…» и оставила её такой навсегда.
  [ -n "$WORKER_URL" ] && [ "$DRY_RUN" != "1" ] || return 0
  # source — чтобы застрявшее «выполняется» называло держателя записи.
  jq -n --arg kf "$(key_field "$1")" --arg k "$1" --arg st "$2" --arg src "$SRC" \
     '{($kf): $k, status:$st, source:$src, attempt_id:env.IMPORT_ATTEMPT_ID, attempt_started_at:env.IMPORT_ATTEMPT_STARTED_AT}' \
    > "$TMP_DIR/body.json" && post_body "$TMP_DIR/body.json"
}
post_error() {  # $1 = ключ, $2 = текст
  [ -n "$WORKER_URL" ] || return 0
  jq -n --arg kf "$(key_field "$1")" --arg k "$1" --arg er "$2" --arg src "$SRC" \
     '{($kf): $k, status:"failed", error:$er, source:$src, attempt_id:env.IMPORT_ATTEMPT_ID, attempt_started_at:env.IMPORT_ATTEMPT_STARTED_AT}' \
    > "$TMP_DIR/body.json" && post_body "$TMP_DIR/body.json"
}
post_summary() {  # $1 = ключ дампа, $2 = статус, $3 = summary импортёра
  [ -n "$WORKER_URL" ] || return 0
  # Пейлоад ОДИН с облаком: ops/import_result_body.jq. Своя сборка здесь
  # означала бы молча разъехавшиеся счётчики — этим проект уже болел дважды.
  jq -c --arg dk "$1" --arg st "$2" --arg ru "" --arg src "$SRC" \
     -f "$REPO/ops/import_result_body.jq" "$3" > "$TMP_DIR/body.json" \
    && post_body "$TMP_DIR/body.json"
}
post_case_summary() {  # $1 = ключ задания, $2 = статус, $3 = summary скрипта
  [ -n "$WORKER_URL" ] || return 0
  # Свой общий файл — у канала пачек другой ключ и другие счётчики.
  jq -c --arg jk "$1" --arg st "$2" --arg ru "" --arg src "$SRC" \
     -f "$REPO/ops/add_case_result_body.jq" "$3" > "$TMP_DIR/body.json" \
    && post_body "$TMP_DIR/body.json"
}

# ── Коммит и пуш результата одной обработанной записи ────────────────────────
# Общее тело обоих каналов: список файлов и ретраи push'а обязаны быть ОДНИ,
# иначе разъедутся молча (этим проект уже болел — см. ops/stage_data_files.sh).
commit_data() {  # $1 = сообщение коммита
  if [ "$REGIONAL_STORE" = 1 ]; then
    "$PYTHON" ops/vps-run/regional_store.py publish >>"$LOG" 2>&1 || return 1
    flush_result_outbox published
    return 0
  fi
  # Список файлов ОДИН с облаком: пути спрашиваются у court_monitor.config.
  bash ops/stage_data_files.sh >>"$LOG" 2>&1 || return 1
  if git diff --cached --quiet; then
    log "  изменений в данных нет — проверяю публикацию накопленных коммитов"
  else
  git -c user.name="Court Monitor ($SRC_LABEL)" -c user.email="bot@court-monitor.local" \
      commit -m "$1" >>"$LOG" 2>&1 || return 1
  fi
  # Ретраи: облачный джоб или парсинг могли запушить между pull и push.
  local i
  for i in 1 2 3; do
    if git push "$GIT_URL" HEAD:main >>"$LOG" 2>&1; then
      flush_result_outbox published
      return 0
    fi
    log "  push отклонён — подтягиваю чужие коммиты и повторяю ($i/3)"
    git pull --rebase --autostash "$GIT_URL" main >>"$LOG" 2>&1
    sleep 3
  done
  git push "$GIT_URL" HEAD:main >>"$LOG" 2>&1 || return 1
  flush_result_outbox published
}
commit_and_push() {  # $1 = имя суда, $2 = added, $3 = added_bank
  local suffix=""
  [ "$3" != "0" ] && suffix=" · 🏦 +$3 в трек"
  commit_data "📥 Импорт ($SRC_LABEL): $1 +$2$suffix"
}
commit_and_push_case() {  # $1 = сколько дел добавлено пачкой
  commit_data "📌 Точечное добавление ($SRC_LABEL): +$1"
}

# Пометка «повтор не поможет» в тексте ошибки сводки: очередь
# (import_queue.jq, NO_RETRY_MARK) такую failed-запись больше не берёт.
# Текст ОДИН на скрипт и jq — менять парой (страж test_mac_import_dumps.py).
NO_RETRY_MARK="повтор не поможет — вставьте выдачу заново"
mark_no_retry() {  # $1 = summary.json
  jq --arg m "$NO_RETRY_MARK" \
     '.error = ((.error // "ошибка импортёра") + " · " + $m)' \
     "$1" > "$1.tmp" && mv "$1.tmp" "$1"
}

# ── Один импорт: дамп-файл → cases.json → отчёт ──────────────────────────────
run_import() {  # $1 = файл, $2 = домен, $3 = оператор, $4 = ключ, $5/$6 = раздел
  local dump="$1" domain="$2" operator="$3" key="$4"
  local delo_id="${5:-}" section="${6:-}"
  local summary="$TMP_DIR/summary.json" rc=0 added added_bank court status
  rm -f "$summary"
  # Позиционные аргументы совместимы с bash 3.2 и сохраняют кавычки; старые
  # задания не передают новые флаги, раздел для них распознаётся из дампа.
  set -- "$dump" --court-domain "$domain" --operator "$operator"
  [ -z "$delo_id" ] || set -- "$@" --delo-id "$delo_id"
  [ -z "$section" ] || set -- "$@" --section "$section"
  [ "$DRY_RUN" != "1" ] || set -- "$@" --dry-run
  IMPORT_SUMMARY_PATH="$summary" "$PYTHON" scripts/import_search_dump.py "$@" \
    >>"$LOG" 2>&1 || rc=$?
  if [ ! -s "$summary" ]; then
    log "  ERROR: импортёр упал до разбора дампа (код $rc)"
    [ -n "$key" ] && post_error "$key" \
      "$SRC_LABEL: импортёр упал до разбора дампа (код $rc)"
    return 1
  fi
  added=$(jq -r '.added // 0' "$summary")
  added_bank=$(jq -r '.added_bank // 0' "$summary")
  court=$(jq -r '.court // .court_domain // "?"' "$summary")
  log "  итог: +$added в картотеку · +$added_bank в иски банка (код $rc)"

  status=done
  if [ "$rc" -ne 0 ]; then
    # Любой ненулевой код импортёра — вердикт о САМОМ дампе (2 код на
    # странице, 3 таблицы нет, 4 суд не в реестре, 5 чужой суд): повтор с
    # тем же телом даст то же самое. Маркер в тексте ошибки — гейт очереди
    # (import_queue.jq не берёт failed с ним): без него запись крутилась
    # каждым слотом до истечения TTL (08.09.2026: три «текстовых» дампа Урала
    # × 5 слотов в день, сервис каждый слот «failed»).
    status=failed
    mark_no_retry "$summary"
  elif [ "$DRY_RUN" = "1" ]; then
    log "  DRY-RUN: коммит и отчёт пропущены"
    return 0
  elif ! commit_and_push "$court" "$added" "$added_bank"; then
    # Зеркало облака: «done» только когда И импорт отработал, И данные уехали.
    status=failed
    jq --arg lbl "$SRC_LABEL" \
       '.publication_pending = true | .error = ($lbl + ": дамп обработан, публикация данных ещё не подтверждена")' \
      "$summary" > "$summary.tmp" && mv "$summary.tmp" "$summary"
    log "  ERROR: публикация данных не подтверждена"
  fi
  [ -n "$key" ] && post_summary "$key" "$status" "$summary"
  [ "$status" = "done" ]
}

# ── Одна точечная пачка: job-JSON → cases.json → отчёт ───────────────────────
# Зеркало run_import(), но канал другой: строки пачки (номера и ссылки на
# карточки) уже лежат в KV, скрипт ходит к судам сам.
#
# ⚠️ Повторяем пачку ЦЕЛИКОМ, а не одни упавшие строки. Во-первых, уже
# добавленное отсеет дедуп (стоит до карточки — лишнего HTTP нет). Во-вторых,
# отчёт ПЕРЕЗАПИСЫВАЕТ счётчики записи журнала: повтор двух строк из двадцати
# оставил бы оператору сводку «+2 добавлено» и спрятал исходные 18.
run_add_cases() {  # $1 = файл задания, $2 = ключ|""
  local job="$1" key="$2"
  local summary="$TMP_DIR/case_summary.json" rc=0 added lost items status
  local dry=""
  rm -f "$summary"
  [ "$DRY_RUN" = "1" ] && dry="--dry-run"
  IMPORT_SUMMARY_PATH="$summary" "$PYTHON" scripts/add_cases_targeted.py \
    --job "$job" $dry >>"$LOG" 2>&1 || rc=$?
  if [ ! -s "$summary" ]; then
    log "  ERROR: скрипт упал до разбора задания (код $rc)"
    [ -n "$key" ] && post_error "$key" \
      "$SRC_LABEL: скрипт упал до разбора задания (код $rc)"
    return 1
  fi
  added=$(jq -r '(.added_main // 0) + (.added_bank // 0) + (.reactivated // 0) + (.promoted // 0)' "$summary")
  lost=$(jq -r '.fetch_error // 0' "$summary")
  items=$(jq -r '.items // 0' "$summary")
  log "  итог: +$added из $items строк · $lost без карточки (код $rc)"

  status=done
  if [ "$rc" -ne 0 ]; then
    status=failed
    # 5 = задание нечитаемо — повтор бесполезен; 4 = тотальный сетевой сбой —
    # следующий слот возьмёт снова.
    [ "$rc" -eq 5 ] && mark_no_retry "$summary"
  elif [ "$DRY_RUN" = "1" ]; then
    log "  DRY-RUN: коммит и отчёт пропущены"
    return 0
  elif ! commit_and_push_case "$added"; then
    # Зеркало облака: «done» только когда И скрипт отработал, И данные уехали.
    status=failed
    jq --arg lbl "$SRC_LABEL" \
       '.publication_pending = true | .error = ($lbl + ": пачка обработана, публикация данных ещё не подтверждена")' \
      "$summary" > "$summary.tmp" && mv "$summary.tmp" "$summary"
    log "  ERROR: публикация данных не подтверждена"
  fi
  [ -n "$key" ] && post_case_summary "$key" "$status" "$summary"
  [ "$status" = "done" ]
}

# ── Режим 1: локальный файл (Worker не участвует) ────────────────────────────
if [ -n "$FILE_ARG" ]; then
  [ -f "$FILE_ARG" ] || die "нет файла дампа: $FILE_ARG"
  [ -n "$COURT_ARG" ] || die "с --file обязателен --court <домен суда>"
  courts_gate manual
  log "Локальный дамп: $FILE_ARG · суд $COURT_ARG"
  if run_import "$FILE_ARG" "$COURT_ARG" "${USER:-оператор} ($SRC_LABEL)" "" "$DELO_ID_ARG" "$SECTION_ARG"; then
    notify "Дамп импортирован ($COURT_ARG)"
    log "Готово"
    exit 0
  fi
  die "импорт локального дампа не удался (см. лог)"
fi

# ── Режим 2: очередь Worker'а ────────────────────────────────────────────────
if [ -z "$WORKER_URL" ] || [ -z "$OWNER_SECRET" ]; then
  log "Нет $WORKER_CONF (url/owner_secret) — очередь не забрать, выход"
  exit 0
fi
# Каким секретом ходим (push_secret или владельческий) — решает Worker, а не
# содержимое файла: чужой токен в push_secret иначе ронял бы весь импорт.
resolve_worker_auth \
  || die "Worker не принял ни один секрет (401) — проверьте owner_secret в $WORKER_CONF"
log "Канал импорта: авторизуемся ключом $AUTH_KIND"

if [ "$REGIONAL_STORE" = 1 ] && [ "$DRY_RUN" != 1 ] && [ -d "$RESULT_OUTBOX" ] \
    && grep -q '"publication_pending"[[:space:]]*:[[:space:]]*true' "$RESULT_OUTBOX"/*.json 2>/dev/null; then
  commit_data "Восстановление публикации импорта" || die "не удалось завершить публикацию импорта"
else
  flush_result_outbox
fi
if ! fetch_import_journal; then
  die "журнал импортов не читается ($WORKER_URL/admin/import-log)"
fi

# Кого берём — правила в ops/mac-local-run/import_queue.jq (отдельным файлом,
# чтобы их проверял тест, а не только глаза).
NOW=$(date +%s)
jq -r --argjson now "$NOW" --argjson ttl "$DUMP_TTL" --argjson grace "$STARTED_GRACE" \
   --argjson cgrace "$CASE_STARTED_GRACE" \
   -f "$REPO/ops/mac-local-run/import_queue.jq" "$TMP_DIR/log.json" \
   > "$TMP_DIR/queue.tsv" \
  || die "не разобрал журнал импортов (jq)"

QUEUE=$(wc -l < "$TMP_DIR/queue.tsv" | tr -d ' ')
if [ "$QUEUE" = "0" ]; then
  log "Очередь пуста — необработанных записей за сутки нет (к судам не ходили)"
  exit 0
fi
log "К обработке записей: $QUEUE"
# Работа точно есть — теперь можно идти к судам (маршруты, реальная проба, git).
if grep -qv $'^writ_waiver\t' "$TMP_DIR/queue.tsv"; then
  courts_gate queued "$QUEUE"
fi

run_regional_writ() {
  local uuid="$1" key="import:writ:$1" job="$TMP_DIR/writ.json"
  local receipt="$LOG_DIR/.runtime/writ-results/$1.json" summary="$TMP_DIR/writ-result.json"
  [ "$REGIONAL_STORE" = 1 ] && [[ "$uuid" =~ ^[0-9a-f-]{36}$ ]] || return 1
  [ "$DRY_RUN" != 1 ] || return 0
  # Повтор после потери ответа передаёт старый результат. Действие оператора
  # нельзя применять заново после более поздней отмены.
  if [ -f "$receipt" ]; then
    post_body "$receipt"
    return
  fi
  new_attempt || return 1
  post_status "$key" started || return 1
  worker_cfg "/add-case-job?key=$key"
  curl -fsS --compressed -m 60 -A "$UA" -K "$CURL_CFG" -o "$job" || return 1
  jq -e --arg id "$uuid" --arg r "$CM_WRIT_REGION" \
    '.kind=="writ_waiver" and .uuid==$id and .storage_region==$r and
     (.action=="set" or .action=="clear") and (.items | type=="array" and length>0 and length<=60)' \
    "$job" >/dev/null || return 1
  IMPORT_SUMMARY_PATH="$summary" "$PYTHON" scripts/mark_writ_waived.py --job "$job" >>"$LOG" 2>&1 || return 1
  commit_data "Обновление отметок по исполнительным листам" || return 1
  mkdir -p "$LOG_DIR/.runtime/writ-results" && chmod 700 "$LOG_DIR/.runtime/writ-results" || return 1
  jq -ce --arg k "$key" --arg r "$CM_WRIT_REGION" \
    'select(.region==$r and .dry_run==false) |
    {job_key:$k, status:"done", source:"vps", items, waived, updated, cleared, refused, not_found, lines,
     attempt_id:env.IMPORT_ATTEMPT_ID, attempt_started_at:env.IMPORT_ATTEMPT_STARTED_AT}' \
    "$summary" > "$receipt.tmp" && mv "$receipt.tmp" "$receipt" && post_body "$receipt"
}

rc=0
done_n=0
# Читаем очередь с ОТДЕЛЬНОГО дескриптора: git/ssh внутри цикла иначе могли бы
# съесть остаток файла со stdin, и часть дампов молча не обработалась бы.
while IFS=$'\t' read -r f1 f2 f3 f4 f5 f6 f7 <&3; do
  if [ "$f1" = writ_waiver ]; then
    if run_regional_writ "$f2"; then
      done_n=$((done_n + 1))
    else
      log "Пометка ИЛ не подтверждена. Следующие пометки ждут восстановления очереди"
      rc=1
      break
    fi
    continue
  fi
  # ⚠️ Разбор ТЕРПИМ к старому формату очереди намеренно. LaunchAgent гоняет
  # ЭТОТ скрипт (из клона-эталона) по ВСЕМ территориям, а import_queue.jq
  # берётся из клона территории — между деплоем эталона и merge в форк они
  # неизбежно разной версии. Прежняя очередь отдавала 4 поля без канала, и
  # жёсткий разбор на 5 сдвинул бы их все: домен уехал бы в uuid, и работающий
  # канал дампов территории сломался бы молча на весь период раскатки.
  if [ "$f1" = "dump" ] || [ "$f1" = "case" ]; then
    kind="$f1"; uuid="$f2"; domain="$f3"; operator="$f4"; prev="$f5"
    delo_id="$f6"; section="$f7"
  else
    kind="dump"; uuid="$f1"; domain="$f2"; operator="$f3"; prev="$f4"
    delo_id=""; section=""
  fi
  # Прочерк — способ передать пустое значение через TSV (см. dash в
  # import_queue.jq): без него пустой домен пачки или оператор без имени
  # схлопнули бы табы и сдвинули оставшиеся поля.
  [ "$domain" = "-" ] && domain=""
  [ "$operator" = "-" ] && operator=""
  [ "$delo_id" = "-" ] && delo_id=""
  [ "$section" = "-" ] && section=""
  [ -n "$uuid" ] || continue
  # ⚠️ Фигурные скобки обязательны: `«$prev»` bash 3.2 в локали Терминала
  # разбирает как имя «prev»» (первый байт ёлочки — 0xC2 — приклеивается к
  # имени), и при `set -u` прогон падает на первой же записи. В локали C та же
  # строка работает — поэтому дефект пережил и bash -n, и репетицию.
  if [ "$kind" = "case" ]; then
    # Точечная пачка из админки: строки (номера/ссылки) лежат в KV заданием,
    # суд у каждой строки может быть свой — домена у записи нет.
    key="import:case:$uuid"
    log "→ точечная пачка · оператор ${operator:-—} · в журнале «${prev:-?}» · $uuid"
    job="$TMP_DIR/case_job.json"
    new_attempt || die "не удалось создать идентификатор попытки"
    post_status "$key" started
    worker_cfg "/add-case-job?key=$key"
    if ! curl -f -s --compressed -m 60 -A "$UA" -K "$CURL_CFG" -o "$job"; then
      log "  ERROR: задание не скачалось — истёк TTL 24 ч или сеть"
      post_error "$key" "$SRC_LABEL: задание не скачалось из KV (истёк TTL 72 ч?) — отправьте пачку заново"
      rc=1
      continue
    fi
    size=$(wc -c < "$job" | tr -d ' ')
    if [ "$size" -lt 10 ]; then
      log "  ERROR: задание подозрительно мало ($size байт)"
      post_error "$key" "$SRC_LABEL: задание подозрительно мало ($size байт) — отправьте пачку заново"
      rc=1
      continue
    fi
    log "  задание: $size байт"
    if run_add_cases "$job" "$key"; then
      done_n=$((done_n + 1))
    else
      rc=1
    fi
    continue
  fi

  key="import:dump:$uuid"
  log "→ $domain · оператор ${operator:-—} · в журнале «${prev:-?}» · $uuid"
  dump="$TMP_DIR/dump.html"
  new_attempt || die "не удалось создать идентификатор попытки"
  post_status "$key" started
  worker_cfg "/import-dump?key=$key"
  if ! curl -f -s --compressed -m 60 -A "$UA" -K "$CURL_CFG" -o "$dump"; then
    log "  ERROR: дамп не скачался — истёк TTL 24 ч или сеть"
    post_error "$key" "$SRC_LABEL: дамп не скачался из KV (истёк TTL 72 ч?) — вставьте выдачу заново"
    rc=1
    continue
  fi
  size=$(wc -c < "$dump" | tr -d ' ')
  if [ "$size" -lt 512 ]; then
    log "  ERROR: дамп подозрительно мал ($size байт)"
    post_error "$key" "$SRC_LABEL: дамп подозрительно мал ($size байт) — вставьте выдачу заново"
    rc=1
    continue
  fi
  log "  дамп: $size байт"
  if run_import "$dump" "$domain" "$operator" "$key" "$delo_id" "$section"; then
    done_n=$((done_n + 1))
  else
    rc=1
  fi
done 3< "$TMP_DIR/queue.tsv"

log "Готово: обработано $done_n из $QUEUE (код $rc)"
if [ "$rc" -ne 0 ]; then
  alert_telegram "часть записей не обработана ($done_n из $QUEUE) — см. лог резерва"
  notify "Импорт: обработано $done_n из $QUEUE"
else
  notify "Очередь импортов: $done_n из $QUEUE"
fi
exit "$rc"
