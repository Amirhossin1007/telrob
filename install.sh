#!/usr/bin/env bash
# telrob — نصب، اپدیت، ری‌اینستال، مدیریت و حذف ربات انتقال فایل تلگرام به روبیکا
#
# نصب اولیه (فقط همین یک فایل دانلود می‌شود؛ بقیه‌ی پروژه خودکار کلون می‌شود):
#   cd / && sudo curl -fsSL https://raw.githubusercontent.com/Amirhossin1007/telrob/main/install.sh -o install.sh && sudo bash install.sh install
#
# بعد از نصب:
#   telrob                منوی تعاملی
#   telrob <شماره>        اجرای گزینه همان شماره
#   telrob install | update | reinstall | uninstall
#   telrob start|stop|restart [bot|worker|all]
#   telrob status | logs | config

set -o pipefail

REPO_URL="${TELROB_REPO:-https://github.com/Amirhossin1007/telrob.git}"
APP_DIR="${TELROB_DIR:-/opt/telegram-to-rubika}"
# سرویس‌ها با root اجرا می‌شوند
APP_USER="root"
VENV_DIR="$APP_DIR/venv"
ENV_FILE="$APP_DIR/.env"
BIN_CMD="${TELROB_BIN:-/usr/local/bin/telrob}"
BOT_SERVICE="telegram-bot"
WORKER_SERVICE="rubika-worker"
BOT_UNIT="/etc/systemd/system/${BOT_SERVICE}.service"
WORKER_UNIT="/etc/systemd/system/${WORKER_SERVICE}.service"
SVC=()

GREEN='\033[0;32m'; RED='\033[0;31m'; CYAN='\033[0;36m'; YELLOW='\033[1;33m'; NC='\033[0m'
info() { echo -e "${CYAN}[INFO]${NC} $*"; }
ok()   { echo -e "${GREEN}[OK]${NC} $*"; }
warn() { echo -e "${YELLOW}[WARN]${NC} $*"; }
err()  { echo -e "${RED}[ERROR]${NC} $*" >&2; }

# مسیر این فایل (اگر از روی فایل اجرا شده باشد؛ در حالت pipe خالی است)
if [[ -f "${BASH_SOURCE[0]:-}" ]]; then
  SELF="$(readlink -f "${BASH_SOURCE[0]}")"
else
  SELF=""
fi

if [[ $EUID -ne 0 ]]; then
  if [[ -n "$SELF" ]] && command -v sudo >/dev/null 2>&1; then
    exec sudo -- bash "$SELF" "$@"
  fi
  err "این دستور به دسترسی root نیاز دارد. با sudo اجرا کنید."
  exit 1
fi

# ---------- ابزارهای کمکی ----------

is_installed() {
  [[ -f "$BOT_UNIT" && -f "$WORKER_UNIT" ]]
}

need_installed() {
  is_installed && return 0
  err "برنامه نصب نشده است. اجرا کنید: telrob install"
  return 1
}

check_app_files() {
  local f
  for f in telebot.py rub.py requirements.txt; do
    [[ -f "$APP_DIR/$f" ]] || { err "فایل $f در $APP_DIR پیدا نشد."; return 1; }
  done
}

ensure_git() {
  command -v git >/dev/null 2>&1 && return 0
  info "نصب git..."
  apt-get update -y -qq && apt-get install -y -qq git
}

# پروژه را در APP_DIR آماده می‌کند:
#   - اگه git هست: کاری نمی‌کند
#   - اگه کد قبلی بدون git هست: نسخه‌ی گیت‌هاب روی همان پوشه می‌نشیند؛ .env، سشن‌ها و فایل‌های داده دست‌نخورده می‌مانند
#   - اگه پوشه نیست: کلون می‌شود
ensure_repo() {
  if [[ -d "$APP_DIR/.git" ]]; then
    return 0
  fi
  ensure_git || { err "نصب git ناموفق بود."; return 1; }

  if [[ -f "$APP_DIR/telebot.py" || -f "$APP_DIR/rub.py" ]]; then
    local stamp bk
    stamp="$(date +%Y%m%d-%H%M%S)"
    bk="$APP_DIR/backup-$stamp"
    warn "کد قبلی بدون git پیدا شد. نسخه‌ی گیت‌هاب جایگزینش می‌شود و نسخه‌ی قبلی در $bk ذخیره می‌شود."
    mkdir -p "$bk"
    cp -a "$APP_DIR"/*.py "$APP_DIR"/*.txt "$APP_DIR"/install.sh "$bk"/ 2>/dev/null || true
    git -C "$APP_DIR" init -q || { err "git init ناموفق بود."; return 1; }
    git -C "$APP_DIR" remote remove origin 2>/dev/null
    git -C "$APP_DIR" remote add origin "$REPO_URL"
    info "دریافت نسخه‌ی گیت‌هاب..."
    git -C "$APP_DIR" fetch -q origin || { err "دریافت از گیت‌هاب ناموفق بود."; return 1; }
    local branch
    branch="$(git -C "$APP_DIR" symbolic-ref -q --short refs/remotes/origin/HEAD 2>/dev/null)"
    if [[ -z "$branch" ]]; then
      git -C "$APP_DIR" remote set-head origin --auto >/dev/null 2>&1
      branch="$(git -C "$APP_DIR" symbolic-ref -q --short refs/remotes/origin/HEAD 2>/dev/null)"
    fi
    branch="${branch#origin/}"
    [[ -n "$branch" ]] || branch="main"
    git -C "$APP_DIR" checkout -q -f -B "$branch" "origin/$branch" || { err "اعمال نسخه‌ی گیت‌هاب ناموفق بود."; return 1; }
    ok "کد به نسخه‌ی گیت‌هاب به‌روز شد (تنظیمات و سشن‌ها دست‌نخورده)"
    return 0
  fi

  mkdir -p "$(dirname "$APP_DIR")"
  info "دانلود پروژه از گیت‌هاب ($REPO_URL)..."
  if git clone -q "$REPO_URL" "$APP_DIR"; then
    ok "پروژه در $APP_DIR دانلود شد"
  else
    err "دانلود پروژه ناموفق بود. اتصال اینترنت یا آدرس ریپو را بررسی کنید."
    return 1
  fi
}

link_command() {
  chmod +x "$APP_DIR/install.sh"
  install -m 755 "$APP_DIR/install.sh" "$BIN_CMD" && ok "دستور telrob در $BIN_CMD نصب شد (از هر جایی قابل اجراست)"
}

pick_services() {
  case "${1:-all}" in
    bot)    SVC=("$BOT_SERVICE") ;;
    worker) SVC=("$WORKER_SERVICE") ;;
    all)    SVC=("$BOT_SERVICE" "$WORKER_SERVICE") ;;
    *) err "سرویس نامعتبر: $1 (از bot، worker یا all استفاده کنید)"; return 1 ;;
  esac
}

ask_service() {
  echo "  1) ربات    2) worker    3) هر دو"
  read -rp "کدام سرویس؟ " c || return 1
  case "$c" in
    1) pick_services bot ;;
    2) pick_services worker ;;
    3) pick_services all ;;
    *) warn "گزینه نامعتبر"; return 1 ;;
  esac
}

show_active() {
  local s
  for s in "$BOT_SERVICE" "$WORKER_SERVICE"; do
    if systemctl is-active --quiet "$s"; then
      ok "$s: فعال"
    else
      warn "$s: غیرفعال"
    fi
  done
}

state_summary() {
  if ! is_installed; then
    echo "نصب نشده"
    return
  fi
  echo "ربات: $(systemctl is-active "$BOT_SERVICE" 2>/dev/null || true) | worker: $(systemctl is-active "$WORKER_SERVICE" 2>/dev/null || true)"
}

# ---------- نصب ----------

install_packages() {
  info "نصب پیش‌نیازهای سیستم..."
  if ! command -v apt-get >/dev/null 2>&1; then
    err "این اسکریپت فقط روی Debian/Ubuntu پشتیبانی می‌شود."
    return 1
  fi
  if apt-get update -y -qq && apt-get install -y -qq python3 python3-venv python3-pip git curl; then
    ok "پیش‌نیازهای سیستم نصب شدند"
  else
    err "نصب پیش‌نیازها ناموفق بود."
    return 1
  fi
}

setup_venv() {
  info "ساخت محیط مجازی و نصب کتابخانه‌ها (ممکن است چند دقیقه طول بکشد)..."
  [[ -d "$VENV_DIR" ]] || python3 -m venv "$VENV_DIR" || { err "ساخت محیط مجازی ناموفق بود."; return 1; }
  if "$VENV_DIR/bin/pip" install -q -U pip && "$VENV_DIR/bin/pip" install -q -U -r "$APP_DIR/requirements.txt"; then
    ok "کتابخانه‌ها نصب/به‌روز شدند"
  else
    err "نصب کتابخانه‌ها ناموفق بود."
    return 1
  fi
  if "$VENV_DIR/bin/python" -c "from rubpy import Client" >/dev/null 2>&1; then
    ok "rubpy $("$VENV_DIR/bin/python" -c 'import rubpy; print(rubpy.__version__)') آماده است"
  else
    err "rubpy نصب شد ولی import نمی‌شود."
    return 1
  fi
}

ask_config() {
  echo
  info "اطلاعات ربات را وارد کنید"
  info "API_ID و API_HASH از my.telegram.org و توکن از @BotFather"
  echo

  while true; do
    read -rp "API_ID: " API_ID
    [[ "$API_ID" =~ ^[0-9]+$ ]] && break
    warn "API_ID باید فقط عدد باشد."
  done

  while true; do
    read -rsp "API_HASH (ورودی مخفی است): " API_HASH; echo
    [[ "$API_HASH" =~ ^[0-9a-fA-F]{32}$ ]] && break
    warn "API_HASH باید ۳۲ کاراکتر هگزادسیمال باشد."
  done

  while true; do
    read -rsp "BOT_TOKEN (ورودی مخفی است): " BOT_TOKEN; echo
    [[ "$BOT_TOKEN" =~ ^[0-9]+:[A-Za-z0-9_-]+$ ]] && break
    warn "فرمت توکن معتبر نیست (مثل 123456:ABC...)."
  done

  while true; do
    read -rp "ADMIN_USER_ID (آیدی عددی تلگرام ادمین): " ADMIN_USER_ID
    [[ "$ADMIN_USER_ID" =~ ^[0-9]+$ ]] && break
    warn "ADMIN_USER_ID باید فقط عدد باشد."
  done

  info "بررسی توکن ربات..."
  RESP="$(curl -s --max-time 10 "https://api.telegram.org/bot${BOT_TOKEN}/getMe" || true)"
  if grep -q '"ok":true' <<< "$RESP"; then
    ok "توکن معتبر است"
  else
    warn "بررسی توکن انجام نشد (شاید سرور به تلگرام دسترسی ندارد). ادامه می‌دهیم."
  fi

  umask 077
  cat > "$ENV_FILE" << ENVEOF
API_ID=$API_ID
API_HASH=$API_HASH
BOT_TOKEN=$BOT_TOKEN
ADMIN_USER_ID=$ADMIN_USER_ID
RUBIKA_SESSION=rubika_session
ENVEOF
  umask 022
  ok "فایل .env ذخیره شد"
}

fix_permissions() {
  chown -R "$APP_USER":"$APP_USER" "$APP_DIR"
  [[ -f "$ENV_FILE" ]] && chmod 600 "$ENV_FILE"
}

write_unit() {
  local path="$1" desc="$2" script="$3"
  cat > "$path" << UNIT_END
[Unit]
Description=${desc}
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=${APP_USER}
WorkingDirectory=${APP_DIR}
ExecStart=${VENV_DIR}/bin/python ${APP_DIR}/${script}
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
UNIT_END
}

write_units() {
  write_unit "$BOT_UNIT" "Telegram to Rubika - Bot" "telebot.py"
  write_unit "$WORKER_UNIT" "Telegram to Rubika - Worker" "rub.py"
  systemctl daemon-reload
}

do_install() {
  ensure_repo || return 1
  check_app_files || return 1
  install_packages || return 1
  setup_venv || return 1
  mkdir -p "$APP_DIR/downloads" "$APP_DIR/queue" "$APP_DIR/sessions"

  if [[ -f "$ENV_FILE" ]]; then
    read -rp "فایل .env از قبل وجود دارد. بازنویسی شود؟ [y/N]: " a
    if [[ "$a" =~ ^[Yy]$ ]]; then ask_config; else ok "تنظیمات قبلی حفظ شد"; fi
  else
    ask_config
  fi
  [[ -f "$ENV_FILE" ]] || { err ".env ساخته نشد."; return 1; }

  fix_permissions
  info "ساخت سرویس‌های systemd..."
  write_units
  systemctl enable "$BOT_SERVICE" "$WORKER_SERVICE" >/dev/null 2>&1
  systemctl restart "$BOT_SERVICE" "$WORKER_SERVICE"
  link_command
  sleep 3
  show_active
  ok "نصب انجام شد. از این به بعد فقط کافیست بنویسی: telrob"
}

do_reinstall() {
  ensure_repo || return 1
  warn "ری‌اینستال: محیط مجازی و سرویس‌ها از نو ساخته می‌شوند."
  info "تنظیمات (.env)، سشن‌های کاربران و صف حفظ می‌شوند."
  read -rp "ادامه می‌دهی؟ [y/N]: " a
  [[ "$a" =~ ^[Yy]$ ]] || { info "لغو شد."; return 0; }

  systemctl stop "$BOT_SERVICE" "$WORKER_SERVICE" 2>/dev/null
  rm -rf "$VENV_DIR"
  rm -f "$BOT_UNIT" "$WORKER_UNIT"
  systemctl daemon-reload
  do_install
}

# ---------- اپدیت و عملیات ----------

finish_update() {
  setup_venv || return 1
  fix_permissions
  write_units
  link_command
  systemctl restart "$BOT_SERVICE" "$WORKER_SERVICE"
  sleep 2
  show_active
  ok "اپدیت انجام شد"
}

do_update() {
  [[ -d "$APP_DIR/.git" ]] || { err "پروژه پیدا نشد. اول نصب کنید: telrob install"; return 1; }
  need_installed || return 1
  check_app_files || return 1

  local before after
  before="$(md5sum "$APP_DIR/install.sh" | cut -d' ' -f1)"
  info "دریافت آخرین نسخه از گیت‌هاب..."
  if ! git -c safe.directory="$APP_DIR" -C "$APP_DIR" pull --ff-only; then
    err "git pull انجام نشد (احتمالاً تغییرات محلی یا مخزن خصوصی بدون دسترسی)."
    warn "تنظیمات (.env) و سشن‌ها دست‌نخورده ماندند."
    return 1
  fi
  ok "کد به‌روز شد"
  after="$(md5sum "$APP_DIR/install.sh" | cut -d' ' -f1)"
  if [[ "$before" != "$after" ]]; then
    info "خود telrob به‌روز شد؛ ادامه با نسخه جدید..."
    exec bash "$APP_DIR/install.sh" _finish_update
  fi
  finish_update
}

svc_action() {
  local act="$1"
  need_installed || return 1
  info "$act: ${SVC[*]}"
  if systemctl "$act" "${SVC[@]}"; then
    sleep 2
    show_active
  else
    err "$act ناموفق بود. برای بررسی: telrob logs"
    return 1
  fi
}

do_status() {
  if ! is_installed; then
    warn "برنامه نصب نشده است."
    return 0
  fi
  echo
  printf "%-18s %-10s %s\n" "سرویس" "وضعیت" "فعال بعد از ریبوت"
  local s
  for s in "$BOT_SERVICE" "$WORKER_SERVICE"; do
    printf "%-18s %-10s %s\n" "$s" "$(systemctl is-active "$s" 2>/dev/null || true)" "$(systemctl is-enabled "$s" 2>/dev/null || true)"
  done
  if [[ -f "$APP_DIR/queue/tasks.jsonl" ]]; then
    echo "فایل‌های در صف: $(grep -c . "$APP_DIR/queue/tasks.jsonl" 2>/dev/null || echo 0)"
  else
    echo "فایل‌های در صف: 0"
  fi
  if [[ -f "$APP_DIR/queue/processing.json" ]]; then
    echo "در حال آپلود: بله"
  else
    echo "در حال آپلود: خیر"
  fi
}

do_logs() {
  need_installed || return 1
  info "لاگ زنده هر دو سرویس (Ctrl+C برای خروج)"
  journalctl -u "$BOT_SERVICE" -u "$WORKER_SERVICE" -n 50 -f --no-pager
}

do_config() {
  need_installed || return 1
  ask_config
  fix_permissions
  read -rp "سرویس‌ها برای اعمال تغییرات ری‌استارت شوند؟ [Y/n]: " a
  if [[ ! "$a" =~ ^[Nn]$ ]]; then
    systemctl restart "$BOT_SERVICE" "$WORKER_SERVICE"
    sleep 2
    show_active
  fi
}

do_uninstall() {
  warn "این عملیات سرویس‌های ربات و دستور telrob را حذف می‌کند و ربات متوقف می‌شود."
  read -rp "برای ادامه کلمه YES را بنویس: " a
  if [[ "$a" != "YES" ]]; then
    info "لغو شد."
    return 0
  fi

  systemctl stop "$BOT_SERVICE" "$WORKER_SERVICE" 2>/dev/null
  systemctl disable "$BOT_SERVICE" "$WORKER_SERVICE" 2>/dev/null
  rm -f "$BOT_UNIT" "$WORKER_UNIT"
  systemctl daemon-reload
  systemctl reset-failed 2>/dev/null
  rm -f "$BIN_CMD"
  ok "سرویس‌ها و دستور telrob حذف شدند."

  echo
  warn "پوشه‌ی پروژه ($APP_DIR) شامل کد، .env، سشن روبیکای کاربران، آمار و فایل‌های دانلودشده است."
  read -rp "پوشه هم حذف شود؟ [y/N]: " b
  if [[ "$b" =~ ^[Yy]$ ]]; then
    read -rp "برای حذف کامل کلمه DELETE را بنویس: " c
    if [[ "$c" == "DELETE" && -n "$APP_DIR" && "$APP_DIR" != "/" ]]; then
      nohup bash -c "sleep 2; rm -rf -- '$APP_DIR'" >/dev/null 2>&1 &
      ok "پوشه‌ی پروژه بعد از خروج حذف می‌شود."
      exit 0
    fi
    info "پوشه نگه داشته شد."
  fi
  info "برای نصب دوباره: telrob install (یا همان دستور curl)"
}

usage() {
  cat << USAGE_END
استفاده از telrob:

  telrob                     منوی تعاملی
  telrob <شماره>             اجرای گزینه همان شماره (مثلاً telrob 7 = وضعیت)
  telrob install             نصب (کلون پروژه + نصب کامل)
  telrob update              اپدیت از گیت‌هاب و کتابخانه‌ها
  telrob reinstall           ساخت دوباره‌ی محیط و سرویس‌ها (تنظیمات و سشن‌ها حفظ)
  telrob uninstall           حذف سرویس‌ها و دستور telrob
  telrob start   [bot|worker|all]
  telrob stop    [bot|worker|all]
  telrob restart [bot|worker|all]
  telrob status
  telrob logs
  telrob config              ویرایش تنظیمات (.env)

شماره‌های منو:
  1) install    2) update    3) start     4) stop     5) restart
  6) reinstall  7) status    8) logs      9) config  10) uninstall
  0) خروج
USAGE_END
}

# ---------- منوی تعاملی ----------

menu() {
  local c
  while true; do
    echo
    echo "=============================================="
    echo " telrob — انتقال فایل تلگرام به روبیکا"
    echo " وضعیت: $(state_summary)"
    echo "=============================================="
    echo " 1) نصب  ·  telrob install"
    echo " 2) اپدیت (گیت‌هاب + کتابخانه‌ها)  ·  telrob update"
    echo " 3) روشن کردن  ·  telrob start"
    echo " 4) خاموش کردن  ·  telrob stop"
    echo " 5) ری‌استارت  ·  telrob restart"
    echo " 6) ری‌اینستال  ·  telrob reinstall"
    echo " 7) وضعیت  ·  telrob status"
    echo " 8) لاگ زنده  ·  telrob logs"
    echo " 9) ویرایش تنظیمات (.env)  ·  telrob config"
    echo "10) حذف کامل  ·  telrob uninstall"
    echo " 0) خروج"
    echo
    read -rp "شماره گزینه: " c || exit 0
    case "$c" in
      1)  do_install ;;
      2)  do_update ;;
      3)  ask_service && svc_action start ;;
      4)  ask_service && svc_action stop ;;
      5)  ask_service && svc_action restart ;;
      6)  do_reinstall ;;
      7)  do_status ;;
      8)  do_logs ;;
      9)  do_config ;;
      10) do_uninstall ;;
      0)  exit 0 ;;
      *)  warn "گزینه نامعتبر" ;;
    esac
  done
}

# ---------- ورودی ----------

main() {
  local cmd="${1:-}"

  # شماره‌ی گزینه‌ها به نام دستور تبدیل می‌شود
  case "$cmd" in
    1)  cmd=install ;;
    2)  cmd=update ;;
    3)  cmd=start ;;
    4)  cmd=stop ;;
    5)  cmd=restart ;;
    6)  cmd=reinstall ;;
    7)  cmd=status ;;
    8)  cmd=logs ;;
    9)  cmd=config ;;
    10) cmd=uninstall ;;
    0)  exit 0 ;;
  esac

  # اگر این فایل نسخه‌ی داخل پروژه نیست (مثلاً از curl یا /tmp اجرا شده)،
  # نسخه‌ی داخل پروژه را اجرا کن (بعد از کلون در صورت نیاز)
  if [[ "$cmd" != "_finish_update" && "$SELF" != "$APP_DIR/install.sh" ]]; then
    case "$cmd" in
      install|reinstall|update|"")
        ensure_repo || exit 1 ;;
    esac
    if [[ -f "$APP_DIR/install.sh" ]]; then
      exec bash "$APP_DIR/install.sh" "$cmd" "${@:2}"
    fi
    err "پروژه‌ای در $APP_DIR پیدا نشد. اول نصب کنید: telrob install"
    exit 1
  fi

  case "$cmd" in
    "")
      if is_installed; then
        menu
      else
        info "برنامه نصب نیست؛ نصب شروع می‌شود."
        do_install || exit 1
        menu
      fi
      ;;
    install)   do_install ;;
    update)    do_update ;;
    reinstall) do_reinstall ;;
    uninstall) do_uninstall ;;
    start|stop|restart)
      pick_services "${2:-all}" && svc_action "$cmd" ;;
    status)    do_status ;;
    logs)      do_logs ;;
    config)    do_config ;;
    menu)      menu ;;
    _finish_update) finish_update ;;
    help|-h|--help) usage ;;
    *) err "دستور نامعتبر: $cmd"; usage; exit 1 ;;
  esac
}

main "$@"
