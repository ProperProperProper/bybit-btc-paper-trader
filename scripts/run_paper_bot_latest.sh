#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_ROOT"

# Restart means one authoritative bot. Match command lines owned by this
# checkout and the paper_bot binary name; this also catches instances started
# through `cargo run` and release builds, while avoiding other projects.
BOT_PATH="$PROJECT_ROOT/target/release/paper_bot"
LAUNCHD_TARGET="gui/$(id -u)/com.bybit.btc-strategy-lab.paperbot"

# If the LaunchAgent is loaded, rebuild and let launchctl restart it cleanly
# instead of racing with KeepAlive.
if command -v launchctl >/dev/null 2>&1 && launchctl print "$LAUNCHD_TARGET" >/dev/null 2>&1; then
  cargo build --release --bin paper_bot
  [ -x "$BOT_PATH" ] || { echo "paper_bot build did not produce $BOT_PATH" >&2; exit 1; }
  exec launchctl kickstart -k "$LAUNCHD_TARGET"
fi

# Match only a process that actually runs this checkout's bot, not a shell,
# debugger, build command, or wrapper that merely mentions the path.
bot_pids() {
  ps -axo pid=,command= | while read -r pid command; do
    [ "$pid" = "$$" ] && continue
    case "$command" in
      "$BOT_PATH"|"$BOT_PATH"\ *|cargo\ run\ *"$PROJECT_ROOT"*"--bin paper_bot"*)
        printf '%s\n' "$pid"
        ;;
    esac
  done
}

old_pids="$(bot_pids)"
if [ -n "$old_pids" ]; then
  while read -r pid; do
    [ -n "$pid" ] && kill -TERM "$pid" 2>/dev/null || true
  done <<EOF
$old_pids
EOF
fi
# Startup reconciliation can legitimately occupy the runner for 20 seconds.
# Give TERM enough time to reach the owning command loop and checkpoint state
# before resorting to KILL.
for _ in $(seq 1 30); do
  [ -z "$(bot_pids)" ] && break
  sleep 1
done
remaining_pids="$(bot_pids)"
if [ -n "$remaining_pids" ]; then
  while read -r pid; do
    [ -n "$pid" ] && kill -KILL "$pid" 2>/dev/null || true
  done <<EOF
$remaining_pids
EOF
fi
[ -z "$(bot_pids)" ] || { echo "could not stop existing project-local paper bot instance(s)" >&2; exit 1; }

# Stop first, then build. This guarantees that every startup begins with no
# old parent or forked research child, even when compilation is slow.
cargo build --release --bin paper_bot

# Never launch anything except the freshly built project-local paper bot.
[ -x "$BOT_PATH" ] || { echo "paper_bot build did not produce $BOT_PATH" >&2; exit 1; }
exec "$BOT_PATH" "$@"
