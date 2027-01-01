#!/usr/bin/env bash
# tg2rb — install, update, reinstall, manage and remove the Telegram-to-Rubika bot
#
# First install (only this file is downloaded; the rest of the project is cloned automatically):
#   Official release (stable):
#     sudo curl -fsSL https://github.com/Amirhossin1007/tg2rb/releases/latest/download/install.sh -o /root/install.sh && sudo bash /root/install.sh install stable
#   Development branch (dev):
#     sudo curl -fsSL https://raw.githubusercontent.com/Amirhossin1007/tg2rb/dev/install.sh -o /root/install.sh && sudo bash /root/install.sh install dev
#
# After install:
#   tg2rb                                      menu
#   tg2rb <number>                             run the menu item with that number
#   tg2rb install   [stable|dev]
#   tg2rb update    [stable|dev]
#   tg2rb reinstall [stable|dev]
#   tg2rb start|stop|restart [bot|worker|all]
#   tg2rb status | logs | config | uninstall

set -o pipefail

REPO_URL="${TG2RB_REPO:-https://github.com/Amirhossin1007/tg2rb.git}"
REPO_SLUG="${TG2RB_REPO_SLUG:-Amirhossin1007/tg2rb}"
APP_DIR="${TG2RB_DIR:-/opt/tg2rb}"
CHANNEL_FILE="$APP_DIR/.channel"
# services run as root
APP_USER="root"
VENV_DIR="$APP_DIR/venv"
ENV_FILE="$APP_DIR/.env"
BIN_CMD="${TG2RB_BIN:-/usr/local/bin/tg2rb}"
BOT_SERVICE="telegram-bot"
WORKER_SERVICE="rubika-worker"
BOT_UNIT="/etc/systemd/system/${BOT_SERVICE}.service"
WORKER_UNIT="/etc/systemd/system/${WORKER_SERVICE}.service"
SVC=()
TARGET_CHANNEL=""

GREEN='\033[0;32m'; RED='\033[0;31m'; CYAN='\033[0;36m'; YELLOW='\033[1;33m'; BOLD='\033[1m'; DIM='\033[2m'; NC='\033[0m'
info() { echo -e "  ${CYAN}●${NC} $*"; }
ok()   { echo -e "  ${GREEN}✓${NC} $*"; }
warn() { echo -e "  ${YELLOW}!${NC} $*"; }
err()  { echo -e "  ${RED}✗${NC} $*" >&2; }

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
  err "tg2rb is not installed. Run: tg2rb install"
  return 1
}

check_app_files() {
  local f
  for f in bot.py worker.py database.py requirements.txt; do
    [[ -f "$APP_DIR/$f" ]] || { err "File $f not found in $APP_DIR."; return 1; }
  done
}

ensure_git() {
  command -v git >/dev/null 2>&1 && return 0
  info "Installing git..."
  apt-get update -y -qq && apt-get install -y -qq git
}

# ---------- channel helpers ----------

normalize_channel() {
  case "${1:-}" in
    stable|release|latest|"") echo "stable" ;;
    dev|develop|development)  echo "dev" ;;
    *) return 1 ;;
  esac
}

get_saved_channel() {
  if [[ -n "${TG2RB_CHANNEL:-}" ]]; then
    normalize_channel "$TG2RB_CHANNEL" 2>/dev/null && return 0
  fi
  if [[ -f "$CHANNEL_FILE" ]]; then
    local ch
    ch="$(tr -d '[:space:]' < "$CHANNEL_FILE" 2>/dev/null || true)"
    normalize_channel "$ch" 2>/dev/null && return 0
  fi
  echo "stable"
}

save_channel() {
  local ch="$1"
  mkdir -p "$APP_DIR"
  printf '%s\n' "$ch" > "$CHANNEL_FILE"
}

ask_channel() {
  local current
  current="$(get_saved_channel)"
  echo
  echo -e "  ${BOLD}Select Channel${NC}  ${DIM}(current: ${current})${NC}"
  echo -e "   ${GREEN}1)${NC} stable   ${DIM}Official latest GitHub release (recommended)${NC}"
  echo -e "   ${YELLOW}2)${NC} dev      ${DIM}Latest development commits from dev branch${NC}"
  read -rp "  Channel [1/2, Enter=${current}]: " ch_choice || return 1
  case "${ch_choice:-}" in
    "") TARGET_CHANNEL="$current" ;;
    1|stable|release|latest) TARGET_CHANNEL="stable" ;;
    2|dev|develop) TARGET_CHANNEL="dev" ;;
    *) warn "Invalid channel"; return 1 ;;
  esac
}

fetch_latest_release_tag() {
  local api_url="https://api.github.com/repos/${REPO_SLUG}/releases/latest"
  local tag=""
  if command -v curl >/dev/null 2>&1; then
    tag="$(curl -fsSL --max-time 12 "$api_url" 2>/dev/null | sed -n 's/.*"tag_name":[[:space:]]*"\([^"]*\)".*/\1/p' | head -n1)"
  fi
  echo "$tag"
}

current_version_label() {
  local ch ver branch
  if [[ -d "$APP_DIR/.git" ]]; then
    local g=(git -c safe.directory="$APP_DIR" -C "$APP_DIR")
    ver="$("${g[@]}" describe --tags --exact-match 2>/dev/null || true)"
    if [[ -n "$ver" ]]; then
      echo "stable (${ver})"
      return
    fi
    branch="$("${g[@]}" symbolic-ref -q --short HEAD 2>/dev/null || true)"
    ver="$("${g[@]}" rev-parse --short HEAD 2>/dev/null || echo "unknown")"
    if [[ -n "$branch" ]]; then
      echo "${branch} (${ver})"
      return
    fi
    ch="$(get_saved_channel)"
    echo "${ch} (${ver})"
    return
  fi
  echo "unknown"
}

checkout_channel_version() {
  local ch="$1"
  local g=(git -c safe.directory="$APP_DIR" -c core.fileMode=false -C "$APP_DIR")
  if [[ "$ch" == "dev" ]]; then
    info "Fetching latest dev branch from GitHub..."
    "${g[@]}" fetch -q origin dev || { err "Failed to fetch dev branch from GitHub."; return 1; }
    "${g[@]}" checkout -q -f -B dev origin/dev || { err "Failed to switch to dev branch."; return 1; }
    save_channel "dev"
    ok "Switched to dev ($( "${g[@]}" rev-parse --short HEAD ))"
    return 0
  fi

  info "Checking latest official release on GitHub..."
  local tag
  tag="$(fetch_latest_release_tag)"
  if [[ -z "$tag" ]]; then
    err "No official release found on GitHub yet."
    warn "Publish a release first, or install the dev branch with: tg2rb install dev"
    return 1
  fi
  info "Fetching release ${tag}..."
  "${g[@]}" fetch -q --tags origin || { err "Failed to fetch release tags from GitHub."; return 1; }
  "${g[@]}" checkout -q -f "tags/${tag}" || { err "Failed to checkout release ${tag}."; return 1; }
  save_channel "stable"
  ok "Checked out stable release ${tag}"
  return 0
}

# Prepares the project in APP_DIR:
#   - already a git repo: nothing to do
#   - existing code without git: the GitHub version is placed in the same folder;
#     .env, sessions, queue.db and data files are kept
#   - folder missing: clone it
configure_sparse_checkout() {
  local g=(git -c safe.directory="$APP_DIR" -C "$APP_DIR")
  "${g[@]}" config core.sparseCheckout true >/dev/null 2>&1 || return 0
  if "${g[@]}" sparse-checkout init --no-cone >/dev/null 2>&1; then
    "${g[@]}" sparse-checkout set /bot.py /worker.py /database.py /requirements.txt /install.sh >/dev/null 2>&1 || true
  else
    mkdir -p "$APP_DIR/.git/info"
    cat > "$APP_DIR/.git/info/sparse-checkout" << 'SCEOF'
/bot.py
/worker.py
/database.py
/requirements.txt
/install.sh
SCEOF
    "${g[@]}" read-tree -mu HEAD >/dev/null 2>&1 || true
  fi
  rm -f "$APP_DIR/README.md" "$APP_DIR/README-fa.md" "$APP_DIR/.gitignore" "$APP_DIR/.gitattributes" "$APP_DIR/LICENSE" "$APP_DIR/telebot.py" "$APP_DIR/rub.py" "$APP_DIR/queue_db.py"
}

ensure_repo() {
  REPO_JUST_SYNCED=0
  if [[ -d "$APP_DIR/.git" ]]; then
    configure_sparse_checkout
    return 0
  fi
  ensure_git || { err "Could not install git."; return 1; }

  if [[ -f "$APP_DIR/bot.py" || -f "$APP_DIR/worker.py" || -f "$APP_DIR/telebot.py" || -f "$APP_DIR/rub.py" ]]; then
    local stamp bk ch
    ch="${TARGET_CHANNEL:-$(get_saved_channel)}"
    stamp="$(date +%Y%m%d-%H%M%S)"
    bk="$APP_DIR/backup-$stamp"
    warn "Existing code without git found. It will be replaced with the GitHub version; the old code is saved to $bk."
    mkdir -p "$bk"
    cp -a "$APP_DIR"/*.py "$APP_DIR"/*.txt "$APP_DIR"/install.sh "$bk"/ 2>/dev/null || true
    git -C "$APP_DIR" init -q || { err "git init failed."; return 1; }
    git -C "$APP_DIR" remote remove origin 2>/dev/null
    git -C "$APP_DIR" remote add origin "$REPO_URL"
    checkout_channel_version "$ch" || return 1
    REPO_JUST_SYNCED=1
    configure_sparse_checkout
    ok "Code updated to the GitHub version (settings, database and sessions untouched)"
    return 0
  fi

  mkdir -p "$(dirname "$APP_DIR")"
  local ch="${TARGET_CHANNEL:-$(get_saved_channel)}"
  info "Cloning the project from GitHub ($REPO_URL)..."
  if git clone -q "$REPO_URL" "$APP_DIR"; then
    configure_sparse_checkout
    checkout_channel_version "$ch" || return 1
    REPO_JUST_SYNCED=1
    ok "Project cloned to $APP_DIR"
  else
    err "Clone failed. Check your internet connection or the repository URL."
    return 1
  fi
}

link_command() {
  install -m 755 "$APP_DIR/install.sh" "$BIN_CMD" && ok "tg2rb command installed at $BIN_CMD (available from anywhere)"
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
  if command -v python3 >/dev/null 2>&1 \
    && command -v git >/dev/null 2>&1 \
    && command -v curl >/dev/null 2>&1 \
    && python3 -c "import venv, ensurepip" >/dev/null 2>&1; then
    ok "System packages already installed"
    return 0
  fi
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
  local req_file="$APP_DIR/requirements.txt"
  local stamp_file="$VENV_DIR/.requirements.sha256"
  local want_hash="" have_hash=""
  if command -v sha256sum >/dev/null 2>&1 && [[ -f "$req_file" ]]; then
    want_hash="$(sha256sum "$req_file" | awk '{print $1}')"
  fi
  [[ -f "$stamp_file" ]] && have_hash="$(cat "$stamp_file" 2>/dev/null || true)"

  if [[ -x "$VENV_DIR/bin/python" && -n "$want_hash" && "$want_hash" == "$have_hash" ]]; then
    if "$VENV_DIR/bin/python" -c "from rubpy import Client; import telethon, cryptg, aiohttp, aiofiles, pyzipper" >/dev/null 2>&1; then
      ok "Python packages already up to date (skipped reinstall)"
      return 0
    fi
  fi

  info "Creating virtualenv and installing Python packages (this may take a few minutes)..."
  [[ -d "$VENV_DIR" ]] || python3 -m venv "$VENV_DIR" || { err "Could not create the virtualenv."; return 1; }
  if "$VENV_DIR/bin/pip" install -q -U pip && "$VENV_DIR/bin/pip" install -q -r "$req_file"; then
    ok "Python packages installed/updated"
  else
    err "Installing Python packages failed."
    return 1
  fi
  if "$VENV_DIR/bin/python" -c "from rubpy import Client" >/dev/null 2>&1; then
    [[ -n "$want_hash" ]] && printf '%s\n' "$want_hash" > "$stamp_file"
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
    read -rp "ADMIN_USER_ID (numeric Telegram ID, comma-separated for multiple): " ADMIN_USER_ID
    ADMIN_USER_ID="${ADMIN_USER_ID// /}"
    [[ "$ADMIN_USER_ID" =~ ^[0-9]+(,[0-9]+)*$ ]] && break
    warn "ADMIN_USER_ID must be a number or comma-separated numbers (e.g. 123456,789012)."
  done

  info "Checking the bot token..."
  RESP="$(curl -s --max-time 10 -K - <<< "url = \"https://api.telegram.org/bot${BOT_TOKEN}/getMe\"" || true)"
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
ENVEOF
  umask 022
  ok ".env saved"
}

fix_permissions() {
  chown -R "$APP_USER":"$APP_USER" "$APP_DIR"
  [[ -f "$ENV_FILE" ]] && chmod 600 "$ENV_FILE"
  [[ -f "$APP_DIR/bot_session.txt" ]] && chmod 600 "$APP_DIR/bot_session.txt"
  chmod 600 "$APP_DIR"/queue.db "$APP_DIR"/queue.db-wal "$APP_DIR"/queue.db-shm 2>/dev/null || true
  if [[ -d "$APP_DIR/sessions" ]]; then
    chmod 700 "$APP_DIR/sessions"
    chmod 600 "$APP_DIR/sessions"/* 2>/dev/null || true
  fi
  [[ -d "$APP_DIR/downloads" ]] && chmod 700 "$APP_DIR/downloads"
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
  write_unit "$BOT_UNIT" "Telegram to Rubika - Bot" "bot.py"
  write_unit "$WORKER_UNIT" "Telegram to Rubika - Worker" "worker.py"
  systemctl daemon-reload
}

do_install() {
  local ch_arg="${1:-}"
  if [[ -n "$ch_arg" ]]; then
    TARGET_CHANNEL="$(normalize_channel "$ch_arg")" || { err "Unknown channel: $ch_arg (use stable or dev)"; return 1; }
  elif [[ -z "$TARGET_CHANNEL" ]]; then
    TARGET_CHANNEL="$(get_saved_channel)"
  fi
  ensure_repo || return 1
  if [[ "${REPO_JUST_SYNCED:-0}" -ne 1 ]]; then
    checkout_channel_version "$TARGET_CHANNEL" || return 1
  fi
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
  ok "Install complete. From now on just run: tg2rb"
}

do_reinstall() {
  local ch_arg="${1:-}"
  if [[ -n "$ch_arg" ]]; then
    TARGET_CHANNEL="$(normalize_channel "$ch_arg")" || { err "Unknown channel: $ch_arg (use stable or dev)"; return 1; }
  elif [[ -z "$TARGET_CHANNEL" ]]; then
    TARGET_CHANNEL="$(get_saved_channel)"
  fi
  ensure_repo || return 1
  warn "Reinstall (${TARGET_CHANNEL}): the virtualenv and services will be rebuilt."
  info "Settings (.env), user sessions and queue.db are kept."
  read -rp "Continue? [y/N]: " a
  [[ "$a" =~ ^[Yy]$ ]] || { info "Cancelled."; return 0; }

  systemctl stop "$BOT_SERVICE" "$WORKER_SERVICE" 2>/dev/null
  rm -rf "$VENV_DIR"
  rm -f "$BOT_UNIT" "$WORKER_UNIT"
  systemctl daemon-reload
  do_install "$TARGET_CHANNEL"
}

# ---------- update and operations ----------

finish_update() {
  configure_sparse_checkout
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
  [[ -d "$APP_DIR/.git" ]] || { err "Project not found. Install first: tg2rb install"; return 1; }
  need_installed || return 1
  check_app_files || return 1

  local ch_arg="${1:-}"
  local ch
  if [[ -n "$ch_arg" ]]; then
    ch="$(normalize_channel "$ch_arg")" || { err "Unknown channel: $ch_arg (use stable or dev)"; return 1; }
  else
    ch="$(get_saved_channel)"
  fi

  local before after
  before="$(md5sum "$APP_DIR/install.sh" | cut -d' ' -f1)"
  if ! checkout_channel_version "$ch"; then
    warn "Settings (.env), database and sessions were not touched."
    return 1
  fi
  after="$(md5sum "$APP_DIR/install.sh" | cut -d' ' -f1)"
  if [[ "$before" != "$after" ]]; then
    info "tg2rb itself was updated; continuing with the new version..."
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
    err "$act failed. Check: tg2rb logs"
    return 1
  fi
}

do_status() {
  if ! is_installed; then
    warn "tg2rb is not installed."
    return 0
  fi
  echo
  printf "%-18s %-10s %s\n" "service" "state" "enabled on boot"
  local s
  for s in "$BOT_SERVICE" "$WORKER_SERVICE"; do
    printf "%-18s %-10s %s\n" "$s" "$(systemctl is-active "$s" 2>/dev/null || true)" "$(systemctl is-enabled "$s" 2>/dev/null || true)"
  done
  echo "Channel: $(current_version_label)"
  if [[ -f "$APP_DIR/queue.db" && -x "$VENV_DIR/bin/python" ]]; then
    "$VENV_DIR/bin/python" - "$APP_DIR" << 'PYEOF' 2>/dev/null || echo "Queue DB: unavailable"
import sys
sys.path.insert(0, sys.argv[1])
import database
c = database.get_queue_counts()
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
  warn "This removes the bot services and the tg2rb command. The bot will stop."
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
  ok "Services and the tg2rb command were removed."

  echo
  warn "The project folder ($APP_DIR) holds the code, .env, user Rubika sessions, queue.db and downloaded files."
  read -rp "Delete the project folder too? [y/N]: " b
  if [[ "$b" =~ ^[Yy]$ ]]; then
    read -rp "Type DELETE to confirm the full removal: " c
    if [[ "$c" == "DELETE" && -n "$APP_DIR" && "$APP_DIR" != "/" ]]; then
      nohup bash -c 'sleep 2; rm -rf -- "$1"' _ "$APP_DIR" >/dev/null 2>&1 &
      ok "The project folder will be removed after this exits."
      exit 0
    fi
    info "Project folder kept."
  fi
  info "To install again: tg2rb install (or use the curl command)"
}

usage() {
  cat << USAGE_END
Usage: tg2rb

  tg2rb                     interactive menu
  tg2rb <number>            run the menu item with that number (e.g. tg2rb 7 = status)
  tg2rb install   [stable|dev]   install official release or dev branch
  tg2rb update    [stable|dev]   update (or switch channel) and restart
  tg2rb reinstall [stable|dev]   rebuild venv and services (settings and sessions kept)
  tg2rb uninstall                remove the services and the tg2rb command
  tg2rb start   [bot|worker|all]
  tg2rb stop    [bot|worker|all]
  tg2rb restart [bot|worker|all]
  tg2rb status
  tg2rb logs
  tg2rb config              edit settings (.env)

Menu numbers:
  1) install    2) update    3) start     4) stop     5) restart
  6) reinstall  7) status    8) logs      9) config  10) uninstall
  0) exit
USAGE_END
}

# ---------- interactive menu ----------

badge_for_svc() {
  local st
  st="$(systemctl is-active "$1" 2>/dev/null || true)"
  if [[ "$st" == "active" ]]; then
    echo -e "${GREEN}● active${NC}"
  else
    echo -e "${RED}● ${st:-inactive}${NC}"
  fi
}

menu_disk_line() {
  if [[ -d "$APP_DIR" ]]; then
    df -h "$APP_DIR" 2>/dev/null | awk 'NR==2 {print $4 " free / " $2 " total (" $5 " used)"}'
  else
    df -h / 2>/dev/null | awk 'NR==2 {print $4 " free / " $2 " total (" $5 " used)"}'
  fi
}

menu_queue_line() {
  if [[ -f "$APP_DIR/queue.db" && -x "$VENV_DIR/bin/python" ]]; then
    "$VENV_DIR/bin/python" - "$APP_DIR" << 'PYEOF' 2>/dev/null || echo "unavailable"
import sys
sys.path.insert(0, sys.argv[1])
import database
c = database.get_queue_counts()
p = " (paused)" if c["paused"] else ""
print(f"UL:{c['uploading']}  Q:{c['queued']}  DL:{c['downloading']}  ERR:{c['failed_upload']}{p}")
PYEOF
  else
    echo "not initialized"
  fi
}

menu() {
  local c
  while true; do
    clear 2>/dev/null || true
    echo -e "${CYAN}╭──────────────────────────────────────────────────────╮${NC}"
    echo -e "${CYAN}│${NC}  ${BOLD}tg2rb${NC}  ${DIM}•${NC}  Telegram → Rubika Relay Manager            ${CYAN}│${NC}"
    echo -e "${CYAN}╰──────────────────────────────────────────────────────╯${NC}"
    if is_installed; then
      echo -e "  ${DIM}Bot:${NC}     $(badge_for_svc "$BOT_SERVICE")    ${DIM}Worker:${NC} $(badge_for_svc "$WORKER_SERVICE")"
      echo -e "  ${DIM}Channel:${NC} ${CYAN}$(current_version_label)${NC}"
      echo -e "  ${DIM}Queue:${NC}   ${YELLOW}$(menu_queue_line)${NC}"
      echo -e "  ${DIM}Disk:${NC}    ${DIM}$(menu_disk_line)${NC}"
    else
      echo -e "  ${DIM}Status:${NC}  ${YELLOW}not installed${NC}"
    fi
    echo -e "${DIM}  ──────────────────────────────────────────────────────${NC}"
    echo
    echo -e "  ${BOLD}Setup${NC}"
    echo -e "   ${GREEN}1)${NC} Install          ${DIM}tg2rb install${NC}"
    echo -e "   ${GREEN}2)${NC} Update           ${DIM}tg2rb update${NC}"
    echo -e "   ${YELLOW}6)${NC} Reinstall        ${DIM}tg2rb reinstall${NC}"
    echo
    echo -e "  ${BOLD}Service Control${NC}"
    echo -e "   ${CYAN}3)${NC} Start            ${DIM}tg2rb start${NC}"
    echo -e "   ${CYAN}4)${NC} Stop             ${DIM}tg2rb stop${NC}"
    echo -e "   ${CYAN}5)${NC} Restart          ${DIM}tg2rb restart${NC}"
    echo
    echo -e "  ${BOLD}Monitor & Settings${NC}"
    echo -e "   ${CYAN}7)${NC} Status           ${DIM}tg2rb status${NC}"
    echo -e "   ${CYAN}8)${NC} Live Logs        ${DIM}tg2rb logs${NC}"
    echo -e "   ${CYAN}9)${NC} Edit .env        ${DIM}tg2rb config${NC}"
    echo
    echo -e "  ${BOLD}Danger Zone${NC}"
    echo -e "  ${RED}10)${NC} Uninstall        ${DIM}tg2rb uninstall${NC}"
    echo -e "   ${DIM}0) Exit${NC}"
    echo
    echo -e "  ${DIM}Channel: https://t.me/FSITPro  •  GitHub: Amirhossin1007/tg2rb${NC}"
    echo
    read -rp "  Choose [0-10]: " c || exit 0
    case "$c" in
      1)  ask_channel && do_install "$TARGET_CHANNEL" ;;
      2)  ask_channel && do_update "$TARGET_CHANNEL" ;;
      3)  ask_service && svc_action start ;;
      4)  ask_service && svc_action stop ;;
      5)  ask_service && svc_action restart ;;
      6)  ask_channel && do_reinstall "$TARGET_CHANNEL" ;;
      7)  do_status ;;
      8)  do_logs ;;
      9)  do_config ;;
      10) do_uninstall ;;
      0)  exit 0 ;;
      *)  warn "Invalid choice" ;;
    esac
    echo
    read -rp "  Press Enter to continue..." _ || exit 0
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
    err "No project found in $APP_DIR. Install first: tg2rb install"
    exit 1
  fi

  case "$cmd" in
    "")
      if is_installed; then
        menu
      else
        info "tg2rb is not installed; starting the install."
        do_install || exit 1
        menu
      fi
      ;;
    install)   do_install "${2:-}" ;;
    update)    do_update "${2:-}" ;;
    reinstall) do_reinstall "${2:-}" ;;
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