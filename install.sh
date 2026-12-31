#!/usr/bin/env bash
# telrob — مدیریت ربات انتقال فایل تلگرام به روبیکا
#
# بعد از نصب، از هر جایی با دستور زیر اجرا می‌شود:
#   telrob                 منوی تعاملی با شماره‌ها
#   telrob 6               اجرای گزینه شماره ۶ (مثلاً وضعیت)
#   telrob restart bot     ری‌استارت فقط ربات
#   telrob logs            لاگ زنده
#
# اولین نصب (قبل از وجود دستور telrob):  sudo bash install.sh install

set -o pipefail

GREEN='\033[0;32m'; RED='\033[0;31m'; CYAN='\033[0;36m'; YELLOW='\033[1;33m'; NC='\033[0m'
info() { echo -e "${CYAN}[INFO]${NC} $*"; }
ok()   { echo -e "${GREEN}[OK]${NC} $*"; }
warn() { echo -e "${YELLOW}[WARN]${NC} $*"; }
err()  { echo -e "${RED}[ERROR]${NC} $*" >&2; }

# مسیر واقعی فایل (حتی اگه از طریق symlink اجرا شده باشه)
SELF="$(readlink -f "${BASH_SOURCE[0]}")"
APP_DIR="$(dirname "$SELF")"
APP_USER="${SUDO_USER:-root}"
VENV_DIR="$APP_DIR/venv"
ENV_FILE="$APP_DIR/.env"
BIN_LINK="/usr/local/bin/telrob"
BOT_SERVICE="telegram-bot"
WORKER_SERVICE="rubika-worker"
BOT_UNIT="/etc/systemd/system/${BOT_SERVICE}.service"
WORKER_UNIT="/etc/systemd/system/${WORKER_SERVICE}.service"
SVC=()

# اگه بدون sudo اجرا شد، خودش با sudo دوباره اجرا می‌شه
if [[ $EUID -ne 0 ]]; then
  if command -v sudo >/dev/null 2>&1; then
    exec sudo -- bash "$SELF" "$@"
  fi
  err "این دستور به دسترسی root نیاز دارد."
  exit 1
fi

# ---------- ابزارهای کمکی ----------

is_installed() {
  [[ -f "$BOT_UNIT" && -f "$WORKER_UNIT" ]]
}

need_installed() {
  is_installed && return 0
  err "برنامه نصب نشده است. اجرا کنید: sudo bash install.sh install"
  return 1
}

check_app_files() {
  local f
  for f in telebot.py rub.py requirements.txt; do
    [[ -f "$APP_DIR/$f" ]] || { err "فایل $f کنار install.sh پیدا نشد."; return 1; }
  done
}

link_command() {
  ln -sfn "$SELF" "$BIN_LINK" && ok "دستور telrob آماده شد (از هر جایی قابل اجراست)"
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
  # بررسی اینکه نسخه‌ی درست rubpy نصب و قابل import است
  if "$VENV_DIR/bin/python" -c "import rubpy, sys; from rubpy import Client; print(rubpy.__version__)" >/dev/null 2>&1; then
    ok "rubpy $("$VENV_DIR/bin/python" -c 'import rubpy; print(rubpy.__version__)') آماده است"
  else
    err "rubpy نصب شد ولی import نمی‌شود. لاگ را بررسی کنید."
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
  ok "نصب انجام شد. از این به بعد فقط کافیه بنویسی: telrob"
}

# ---------- عملیات ----------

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
  need_installed || return 1
  check_app_files || return 1

  if git -c safe.directory="$APP_DIR" -C "$APP_DIR" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    local before after
    before="$(md5sum "$SELF" | cut -d' ' -f1)"
    info "دریافت آخرین نسخه از گیت‌هاب..."
    if ! git -c safe.directory="$APP_DIR" -C "$APP_DIR" pull --ff-only; then
      err "git pull انجام نشد (احتمالاً تغییرات محلی یا مخزن خصوصی بدون دسترسی)."
      warn "تنظیمات (.env) و سشن‌ها دست‌نخورده ماندند."
      return 1
    fi
    ok "کد به‌روز شد"
    after="$(md5sum "$SELF" | cut -d' ' -f1)"
    # اگه خود این اسکریپت عوض شده، با نسخه جدید ادامه می‌دیم
    if [[ "$before" != "$after" ]]; then
      info "خود telrob به‌روز شد؛ ادامه با نسخه جدید..."
      exec bash "$SELF" _finish_update
    fi
  else
    warn "این پوشه مخزن git نیست؛ فقط کتابخانه‌ها به‌روز می‌شوند."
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
  rm -f "$BIN_LINK"
  ok "سرویس‌ها و دستور telrob حذف شدند."

  echo
  warn "پوشه برنامه ($APP_DIR) شامل .env، سشن روبیکای کاربران، آمار و فایل‌های دانلودشده است."
  read -rp "پوشه هم حذف شود؟ [y/N]: " b
  if [[ "$b" =~ ^[Yy]$ ]]; then
    read -rp "برای حذف کامل کلمه DELETE را بنویس: " c
    if [[ "$c" == "DELETE" && -n "$APP_DIR" && "$APP_DIR" != "/" ]]; then
      nohup bash -c "sleep 2; rm -rf -- '$APP_DIR'" >/dev/null 2>&1 &
      ok "پوشه برنامه بعد از خروج حذف می‌شود."
      exit 0
    fi
    info "پوشه نگه داشته شد."
  fi
  info "برای نصب دوباره: sudo bash install.sh install"
}

usage() {
  cat << USAGE_END
استفاده از telrob:

  telrob                    منوی تعاملی
  telrob <شماره>            اجرای گزینه همان شماره (مثلاً telrob 6 = وضعیت)
  telrob install            نصب یا نصب مجدد
  telrob update             اپدیت از گیت‌هاب و به‌روزرسانی کتابخانه‌ها
  telrob start   [bot|worker|all]
  telrob stop    [bot|worker|all]
  telrob restart [bot|worker|all]
  telrob status             وضعیت سرویس‌ها و صف
  telrob logs               لاگ زنده (Ctrl+C برای خروج)
  telrob config             ویرایش تنظیمات (.env)
  telrob uninstall          حذف سرویس‌ها و دستور telrob

شماره‌های منو:
  1) install   2) update   3) start   4) stop   5) restart
  6) status    7) logs     8) config  9) uninstall   0) خروج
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
    echo " 1) نصب / نصب مجدد  ·  telrob install"
    echo " 2) اپدیت (گیت‌هاب + کتابخانه‌ها)  ·  telrob update"
    echo " 3) روشن کردن  ·  telrob start"
    echo " 4) خاموش کردن  ·  telrob stop"
    echo " 5) ری‌استارت  ·  telrob restart"
    echo " 6) وضعیت  ·  telrob status"
    echo " 7) لاگ زنده  ·  telrob logs"
    echo " 8) ویرایش تنظیمات (.env)  ·  telrob config"
    echo " 9) حذف کامل  ·  telrob uninstall"
    echo " 0) خروج"
    echo
    read -rp "شماره گزینه: " c || exit 0
    case "$c" in
      1) do_install ;;
      2) do_update ;;
      3) ask_service && svc_action start ;;
      4) ask_service && svc_action stop ;;
      5) ask_service && svc_action restart ;;
      6) do_status ;;
      7) do_logs ;;
      8) do_config ;;
      9) do_uninstall ;;
      0) exit 0 ;;
      *) warn "گزینه نامعتبر" ;;
    esac
  done
}

# ---------- ورودی ----------

main() {
  local cmd="${1:-}"

  # شماره گزینه‌ها به دستور تبدیل می‌شن
  case "$cmd" in
    1) cmd=install ;;
    2) cmd=update ;;
    3) cmd=start ;;
    4) cmd=stop ;;
    5) cmd=restart ;;
    6) cmd=status ;;
    7) cmd=logs ;;
    8) cmd=config ;;
    9) cmd=uninstall ;;
    0) exit 0 ;;
  esac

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
    start|stop|restart)
      pick_services "${2:-all}" && svc_action "$cmd" ;;
    status)    do_status ;;
    logs)      do_logs ;;
    config)    do_config ;;
    uninstall) do_uninstall ;;
    menu)      menu ;;
    _finish_update) finish_update ;;
    -h|--help|help) usage ;;
    *) err "دستور نامعتبر: $cmd"; usage; exit 1 ;;
  esac
}

main "$@"
