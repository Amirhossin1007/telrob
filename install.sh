#!/usr/bin/env bash
# telrob — install, update, reinstall, manage and remove the Telegram-to-Rubika bot
#
# First install (only this file is downloaded; the rest of the project is cloned automatically):
#   sudo curl -fsSL https://raw.githubusercontent.com/Amirhossin1007/telrob/main/install.sh -o /root/install.sh && sudo bash /root/install.sh install
#
# After install:
#   telrob                menu
#   telrob <number>       run the menu item with that number
#   telrob install | update | reinstall | uninstall
#   telrob start|stop|restart [bot|worker|all]
#   telrob status | logs | config

set -o pipefail

REPO_URL="${TELROB_REPO:-https://github.com/Amirhossin1007/telrob.git}"
APP_DIR="${TELROB_DIR:-/opt/telegram-to-rubika}"
# services run as root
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

# path of this file (empty when piped)
if [[ -f "${BASH_SOURCE[0]:-}" ]]; then
  SELF="$(readlink -f "${BASH_SOURCE[0]}")"
else
  SELF=""
fi

if [[ $EUID -ne 0 ]]; then
  if [[ -n "$SELF" ]] && command -v sudo >/dev/null 2>&1; then
    exec sudo -- bash "$SELF" "$@"
  fi
  err "This command needs root. Run it with sudo."
  exit 1
fi

# ---------- helpers ----------

is_installed() {
  [[ -f "$BOT_UNIT" && -f "$WORKER_UNIT" ]]
}

need_installed() {
  is_installed && return 0
  err "telrob is not installed. Run: telrob install"
  return 1
}

check_app_files() {
  local f
  for f in telebot.py rub.py queue_db.py requirements.txt; do
    [[ -f "$APP_DIR/$f" ]] || { err "File $f not found in $APP_DIR."; return 1; }
  done
}

ensure_git() {
  command -v git >/dev/null 2>&1 && return 0
  info "Installing git..."
  apt-get update -y -qq && apt-get install -y -qq git
}

# Prepares the project in APP_DIR:
#   - already a git repo: nothing to do
#   - existing code without git: the GitHub version is placed in the same folder;
#     .env, sessions, queue.db and data files are kept
#   - folder missing: clone it
ensure_repo() {
  if [[ -d "$APP_DIR/.git" ]]; then
    return 0
  fi
  ensure_git || { err "Could not install git."; return 1; }

  if [[ -f "$APP_DIR/telebot.py" || -f "$APP_DIR/rub.py" ]]; then
    local stamp bk
    stamp="$(date +%Y%m%d-%H%M%S)"
    bk="$APP_DIR/backup-$stamp"
    warn "Existing code without git found. It will be replaced with the GitHub version; the old code is saved to $bk."
    mkdir -p "$bk"
    cp -a "$APP_DIR"/*.py "$APP_DIR"/*.txt "$APP_DIR"/install.sh "$bk"/ 2>/dev/null || true
    git -C "$APP_DIR" init -q || { err "git init failed."; return 1; }
    git -C "$APP_DIR" remote remove origin 2>/dev/null
    git -C "$APP_DIR" remote add origin "$REPO_URL"
    info "Fetching the GitHub version..."
    git -C "$APP_DIR" fetch -q origin || { err "Fetch from GitHub failed."; return 1; }
    local branch
    branch="$(git -C "$APP_DIR" symbolic-ref -q --short refs/remotes/origin/HEAD 2>/dev/null)"
    if [[ -z "$branch" ]]; then
      git -C "$APP_DIR" remote set-head origin --auto >/dev/null 2>&1
      branch="$(git -C "$APP_DIR" symbolic-ref -q --short refs/remotes/origin/HEAD 2>/dev/null)"
    fi
    branch="${branch#origin/}"
    [[ -n "$branch" ]] || branch="main"
    git -C "$APP_DIR" checkout -q -f -B "$branch" "origin/$branch" || { err "Could not apply the GitHub version."; return 1; }
    ok "Code updated to the GitHub version (settings, database and sessions untouched)"
    return 0
  fi

  mkdir -p "$(dirname "$APP_DIR")"
  info "Cloning the project from GitHub ($REPO_URL)..."
  if git clone -q "$REPO_URL" "$APP_DIR"; then
    ok "Project cloned to $APP_DIR"
  else
    err "Clone failed. Check your internet connection or the repository URL."
    return 1
  fi
}

link_command() {
  chmod +x "$APP_DIR/install.sh"
  install -m 755 "$APP_DIR/install.sh" "$BIN_CMD" && ok "telrob command installed at $BIN_CMD (available from anywhere)"
}

pick_services() {
  case "${1:-all}" in
    bot)    SVC=("$BOT_SERVICE") ;;
    worker) SVC=("$WORKER_SERVICE") ;;
    all)    SVC=("$BOT_SERVICE" "$WORKER_SERVICE") ;;
    *) err "Unknown service: $1 (use bot, worker or all)"; return 1 ;;
  esac
}

ask_service() {
  echo "  1) bot    2) worker    3) both"
  read -rp "Which service? " c || return 1
  case "$c" in
    1) pick_services bot ;;
    2) pick_services worker ;;
    3) pick_services all ;;
    *) warn "Invalid choice"; return 1 ;;
  esac
}

show_active() {
  local s
  for s in "$BOT_SERVICE" "$WORKER_SERVICE"; do
    if systemctl is-active --quiet "$s"; then
      ok "$s: active"
    else
      warn "$s: inactive"
    fi
  done
}

state_summary() {
  if ! is_installed; then
    echo "not installed"
    return
  fi
  echo "bot: $(systemctl is-active "$BOT_SERVICE" 2>/dev/null || true) | worker: $(systemctl is-active "$WORKER_SERVICE" 2>/dev/null || true)"
}

# ---------- install ----------

install_packages() {
  info "Installing system packages..."
  if ! command -v apt-get >/dev/null 2>&1; then
    err "This script only supports Debian/Ubuntu."
    return 1
  fi
  if apt-get update -y -qq && apt-get install -y -qq python3 python3-venv python3-pip git curl; then
    ok "System packages installed"
  else
    err "Installing system packages failed."
    return 1
  fi
}

setup_venv() {
  info "Creating virtualenv and installing Python packages (this may take a few minutes)..."
  [[ -d "$VENV_DIR" ]] || python3 -m venv "$VENV_DIR" || { err "Could not create the virtualenv."; return 1; }
  if "$VENV_DIR/bin/pip" install -q -U pip && "$VENV_DIR/bin/pip" install -q -U -r "$APP_DIR/requirements.txt"; then
    ok "Python packages installed/updated"
  else
    err "Installing Python packages failed."
    return 1
  fi
  if "$VENV_DIR/bin/python" -c "from rubpy import Client" >/dev/null 2>&1; then
    ok "rubpy $("$VENV_DIR/bin/python" -c 'import rubpy; print(rubpy.__version__)') is ready"
  else
    err "rubpy installed but cannot be imported."
    return 1
  fi
}

ask_config() {
  echo
  info "Enter the bot settings"
  info "API_ID and API_HASH come from my.telegram.org, the token from @BotFather"
  echo

  while true; do
    read -rp "API_ID: " API_ID
    [[ "$API_ID" =~ ^[0-9]+$ ]] && break
    warn "API_ID must be a number."
  done

  while true; do
    read -rsp "API_HASH (input hidden): " API_HASH; echo
    [[ "$API_HASH" =~ ^[0-9a-fA-F]{32}$ ]] && break
    warn "API_HASH must be 32 hexadecimal characters."
  done

  while true; do
    read -rsp "BOT_TOKEN (input hidden): " BOT_TOKEN; echo
    [[ "$BOT_TOKEN" =~ ^[0-9]+:[A-Za-z0-9_-]+$ ]] && break
    warn "Invalid token format (for example 123456:ABC...)."
  done

  while true; do
    read -rp "ADMIN_USER_ID (admin's numeric Telegram ID): " ADMIN_USER_ID
    [[ "$ADMIN_USER_ID" =~ ^[0-9]+$ ]] && break
    warn "ADMIN_USER_ID must be a number."
  done

  info "Checking the bot token..."
  RESP="$(curl -s --max-time 10 "https://api.telegram.org/bot${BOT_TOKEN}/getMe" || true)"
  if grep -q '"ok":true' <<< "$RESP"; then
    ok "Token is valid"
  else
    warn "Could not verify the token (the server may not reach Telegram). Continuing."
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
  ok ".env saved"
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
  mkdir -p "$APP_DIR/downloads" "$APP_DIR/sessions"

  if [[ -f "$ENV_FILE" ]]; then
    read -rp ".env already exists. Overwrite it? [y/N]: " a
    if [[ "$a" =~ ^[Yy]$ ]]; then ask_config; else ok "Keeping existing settings"; fi
  else
    ask_config
  fi
  [[ -f "$ENV_FILE" ]] || { err ".env was not created."; return 1; }

  fix_permissions
  info "Creating systemd services..."
  write_units
  systemctl enable "$BOT_SERVICE" "$WORKER_SERVICE" >/dev/null 2>&1
  systemctl restart "$BOT_SERVICE" "$WORKER_SERVICE"
  link_command
  sleep 3
  show_active
  ok "Install complete. From now on just run: telrob"
}

do_reinstall() {
  ensure_repo || return 1
  warn "Reinstall: the virtualenv and services will be rebuilt."
  info "Settings (.env), user sessions and queue.db are kept."
  read -rp "Continue? [y/N]: " a
  [[ "$a" =~ ^[Yy]$ ]] || { info "Cancelled."; return 0; }

  systemctl stop "$BOT_SERVICE" "$WORKER_SERVICE" 2>/dev/null
  rm -rf "$VENV_DIR"
  rm -f "$BOT_UNIT" "$WORKER_UNIT"
  systemctl daemon-reload
  do_install
}

# ---------- update and operations ----------

finish_update() {
  setup_venv || return 1
  fix_permissions
  write_units
  link_command
  systemctl restart "$BOT_SERVICE" "$WORKER_SERVICE"
  sleep 2
  show_active
  ok "Update complete"
}

do_update() {
  [[ -d "$APP_DIR/.git" ]] || { err "Project not found. Install first: telrob install"; return 1; }
  need_installed || return 1
  check_app_files || return 1

  local before after
  before="$(md5sum "$APP_DIR/install.sh" | cut -d' ' -f1)"
  info "Fetching the latest version from GitHub..."
  if ! git -c safe.directory="$APP_DIR" -C "$APP_DIR" pull --ff-only; then
    err "git pull failed (probably local changes, or a private repo without access)."
    warn "Settings (.env), database and sessions were not touched."
    return 1
  fi
  ok "Code updated"
  after="$(md5sum "$APP_DIR/install.sh" | cut -d' ' -f1)"
  if [[ "$before" != "$after" ]]; then
    info "telrob itself was updated; continuing with the new version..."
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
    err "$act failed. Check: telrob logs"
    return 1
  fi
}

do_status() {
  if ! is_installed; then
    warn "telrob is not installed."
    return 0
  fi
  echo
  printf "%-18s %-10s %s\n" "service" "state" "enabled on boot"
  local s
  for s in "$BOT_SERVICE" "$WORKER_SERVICE"; do
    printf "%-18s %-10s %s\n" "$s" "$(systemctl is-active "$s" 2>/dev/null || true)" "$(systemctl is-enabled "$s" 2>/dev/null || true)"
  done
  if [[ -f "$APP_DIR/queue.db" && -x "$VENV_DIR/bin/python" ]]; then
    "$VENV_DIR/bin/python" - "$APP_DIR" << 'PYEOF' 2>/dev/null || echo "Queue DB: unavailable"
import sys
sys.path.insert(0, sys.argv[1])
import queue_db
c = queue_db.get_queue_counts()
print(f"Downloading: {c['downloading']} (waiting: {c['waiting_download']})")
print(f"Upload queue: {c['queued']} | Uploading now: {'yes' if c['uploading'] else 'no'}")
PYEOF
  else
    echo "Queue DB: not created yet"
  fi
}

do_logs() {
  need_installed || return 1
  info "Live logs for both services (Ctrl+C to exit)"
  journalctl -u "$BOT_SERVICE" -u "$WORKER_SERVICE" -n 50 -f --no-pager
}

do_config() {
  need_installed || return 1
  ask_config
  fix_permissions
  read -rp "Restart services to apply the changes? [Y/n]: " a
  if [[ ! "$a" =~ ^[Nn]$ ]]; then
    systemctl restart "$BOT_SERVICE" "$WORKER_SERVICE"
    sleep 2
    show_active
  fi
}

do_uninstall() {
  warn "This removes the bot services and the telrob command. The bot will stop."
  read -rp "Type YES to continue: " a
  if [[ "$a" != "YES" ]]; then
    info "Cancelled."
    return 0
  fi

  systemctl stop "$BOT_SERVICE" "$WORKER_SERVICE" 2>/dev/null
  systemctl disable "$BOT_SERVICE" "$WORKER_SERVICE" 2>/dev/null
  rm -f "$BOT_UNIT" "$WORKER_UNIT"
  systemctl daemon-reload
  systemctl reset-failed 2>/dev/null
  rm -f "$BIN_CMD"
  ok "Services and the telrob command were removed."

  echo
  warn "The project folder ($APP_DIR) holds the code, .env, user Rubika sessions, queue.db and downloaded files."
  read -rp "Delete the project folder too? [y/N]: " b
  if [[ "$b" =~ ^[Yy]$ ]]; then
    read -rp "Type DELETE to confirm the full removal: " c
    if [[ "$c" == "DELETE" && -n "$APP_DIR" && "$APP_DIR" != "/" ]]; then
      nohup bash -c "sleep 2; rm -rf -- '$APP_DIR'" >/dev/null 2>&1 &
      ok "The project folder will be removed after this exits."
      exit 0
    fi
    info "Project folder kept."
  fi
  info "To install again: telrob install (or use the curl command)"
}

usage() {
  cat << USAGE_END
Usage: telrob

  telrob                     interactive menu
  telrob <number>            run the menu item with that number (e.g. telrob 7 = status)
  telrob install             install (clone project + full setup)
  telrob update              update from GitHub and Python packages
  telrob reinstall           rebuild the virtualenv and services (settings and sessions kept)
  telrob uninstall           remove the services and the telrob command
  telrob start   [bot|worker|all]
  telrob stop    [bot|worker|all]
  telrob restart [bot|worker|all]
  telrob status
  telrob logs
  telrob config              edit settings (.env)

Menu numbers:
  1) install    2) update    3) start     4) stop     5) restart
  6) reinstall  7) status    8) logs      9) config  10) uninstall
  0) exit
USAGE_END
}

# ---------- interactive menu ----------

menu() {
  local c
  while true; do
    echo
    echo "=============================================="
    echo " telrob — Telegram to Rubika file transfer"
    echo " Status: $(state_summary)"
    echo "=============================================="
    echo " 1) Install  ·  telrob install"
    echo " 2) Update (GitHub + packages)  ·  telrob update"
    echo " 3) Start  ·  telrob start"
    echo " 4) Stop  ·  telrob stop"
    echo " 5) Restart  ·  telrob restart"
    echo " 6) Reinstall  ·  telrob reinstall"
    echo " 7) Status  ·  telrob status"
    echo " 8) Live logs  ·  telrob logs"
    echo " 9) Edit settings (.env)  ·  telrob config"
    echo "10) Uninstall  ·  telrob uninstall"
    echo " 0) Exit"
    echo
    read -rp "Choose: " c || exit 0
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
      *)  warn "Invalid choice" ;;
    esac
  done
}

# ---------- entry point ----------

main() {
  local cmd="${1:-}"

  # menu numbers map to command names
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

  # If this file is not the copy inside the project (e.g. run via curl or from /root),
  # run the project copy instead (cloning first when needed)
  if [[ "$cmd" != "_finish_update" && "$SELF" != "$APP_DIR/install.sh" ]]; then
    case "$cmd" in
      install|reinstall|update|"")
        ensure_repo || exit 1 ;;
    esac
    if [[ -f "$APP_DIR/install.sh" ]]; then
      exec bash "$APP_DIR/install.sh" "$cmd" "${@:2}"
    fi
    err "No project found in $APP_DIR. Install first: telrob install"
    exit 1
  fi

  case "$cmd" in
    "")
      if is_installed; then
        menu
      else
        info "telrob is not installed; starting the install."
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
    *) err "Unknown command: $cmd"; usage; exit 1 ;;
  esac
}

main "$@"