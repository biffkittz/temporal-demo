#!/usr/bin/env bash
# ════════════════════════════════════════════════════════════════════════════════════════════════════════════
# doctor.sh - check that this machine can run the demo and build the code. CHECKS ONLY: it installs and changes
# nothing. For anything missing it prints the command or link that fixes it.
#
#   scripts/doctor.sh       Run every check. Exit code 1 if something the DEMO needs is missing or blocked.
#   scripts/doctor.sh -h    This help.
#
# The demo needs:     Docker (daemon running, Compose v2+), bash, curl, python3 3.12+ (the scripts use 3.12
#                     f-string syntax), and the host ports in .env free (or used by this demo's own containers).
# Development needs:  the .NET 10 SDK, to build, run the tests or debug a worker from your IDE. Reported as a
#                     warning only: the demo itself builds inside Docker.
# Recommended:        about 4 CPUs and 6 GB RAM for Docker; on WSL2, the repo in the Linux filesystem (not /mnt/c).
# ════════════════════════════════════════════════════════════════════════════════════════════════════════════
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
set +e # every check handles its own failure: report everything, never stop half-way

case "${1:-}" in
  -h|--help|help) sed -n '3,14p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
  "") ;;
  *) die "Unknown argument '$1'. Usage: scripts/doctor.sh [-h]" ;;
esac

problems=0 # things the demo needs
dev_ready=1
pass()    { printf '  \033[32m✔\033[0m %s\n' "$*"; }
fail()    { printf '  \033[31m✘\033[0m %s\n' "$*"; problems=$((problems + 1)); }
soft()    { printf '  \033[33m!\033[0m %s\n' "$*"; }
note()    { printf '  \033[36m▸\033[0m %s\n' "$*"; }
hint()    { local line; for line in "$@"; do printf '      \033[2m%s\033[0m\n' "$line"; done; }
section() { printf '\n\033[1m%s\033[0m\n' "$*"; }
cols()    { printf '%-12s %-30s ' "$1" "$2"; }

# version_at_least MIN HAVE: compares major.minor ("3.12" vs "3.14.4").
version_at_least() {
  local IFS=. want have
  read -r -a want <<<"$1"
  read -r -a have <<<"$2"
  [[ ${have[0]:-} =~ ^[0-9]+$ && ${have[1]:-0} =~ ^[0-9]+$ ]] || return 1
  ((have[0] > want[0] || (have[0] == want[0] && ${have[1]:-0} >= want[1])))
}

os=$(uname -s)
wsl=0
[[ $os == Linux ]] && grep -qi microsoft /proc/version 2>/dev/null && wsl=1
pkg=other
if [[ $os == Darwin ]]; then pkg=brew; elif command -v apt-get >/dev/null; then pkg=apt; fi

# ── Platform ─────────────────────────────────────────────────────────────────────────────────────────────────
section "Platform"
case "$os" in
  Darwin) pass "macOS $(sw_vers -productVersion 2>/dev/null)" ;;
  Linux)
    distro=$( (. /etc/os-release 2>/dev/null && echo "${PRETTY_NAME:-Linux}") || echo Linux)
    if ((wsl)); then pass "$distro on WSL2"; else pass "$distro"; fi ;;
  MINGW*|MSYS*|CYGWIN*)
    fail "$os shell: run the demo from WSL2 (Ubuntu), not Git Bash or Cygwin"
    hint "In PowerShell: wsl --install -d Ubuntu" ;;
  *) soft "$os: untested; the demo is tested on Linux, WSL2 and macOS" ;;
esac
if ((wsl)); then
  if [[ $ROOT == /mnt/* ]]; then
    soft "The repo is on the Windows filesystem ($ROOT): builds and file I/O are much slower"
    hint "Clone it inside WSL instead, e.g. ~/src/$(basename "$ROOT")"
  else
    pass "Repo is on the Linux filesystem"
  fi
fi

# ── Tools the demo needs ─────────────────────────────────────────────────────────────────────────────────────
section "Tools the demo needs"

if ((BASH_VERSINFO[0] >= 4)); then
  pass "bash ${BASH_VERSINFO[0]}.${BASH_VERSINFO[1]}.${BASH_VERSINFO[2]}"
else
  soft "bash ${BASH_VERSINFO[0]}.${BASH_VERSINFO[1]}: the scripts are only tested with bash 4+"
  [[ $pkg == brew ]] && hint "brew install bash"
fi

if command -v curl >/dev/null; then
  pass "curl $(curl --version 2>/dev/null | awk 'NR == 1 { print $2 }')"
else
  fail "curl not found"
  case $pkg in apt) hint "sudo apt-get install -y curl" ;; brew) hint "brew install curl" ;; esac
fi

python_hint() {
  case $pkg in
    apt) hint "Ubuntu 24.04 or later: sudo apt-get install -y python3" \
              "Older releases ship an older python3: install 3.12+ (e.g. with uv or pyenv) as python3 on your PATH" ;;
    brew) hint "brew install python" ;;
    *) hint "Install Python 3.12+ so that 'python3' on your PATH is 3.12 or later" ;;
  esac
}
if command -v python3 >/dev/null; then
  pyv=$(python3 -c 'import sys; print("%d.%d.%d" % sys.version_info[:3])' 2>/dev/null)
  if version_at_least 3.12 "$pyv"; then
    pass "python3 $pyv"
  else
    fail "python3 ${pyv:-(fails to start)}: the scripts need 3.12+ (they use 3.12 f-string syntax)"
    python_hint
  fi
else
  fail "python3 not found: the scripts need 3.12+"
  python_hint
fi

docker_ok=0
if ! command -v docker >/dev/null; then
  fail "docker not found"
  if [[ $os == Darwin ]]; then
    hint "Install Docker Desktop: https://docs.docker.com/desktop/"
  elif ((wsl)); then
    hint "Either Docker Desktop for Windows, with Settings > Resources > WSL integration on for this distro:" \
         "  https://docs.docker.com/desktop/" \
         "or Docker Engine inside WSL: https://docs.docker.com/engine/install/ubuntu/"
  else
    hint "Install Docker Engine: https://docs.docker.com/engine/install/" \
         "then: sudo usermod -aG docker \"\$USER\" and start a new login shell"
  fi
elif ! info=$(docker info --format '{{.ServerVersion}}|{{.OperatingSystem}}|{{.NCPU}}|{{.MemTotal}}' 2>/dev/null); then
  fail "docker is installed but the Docker daemon isn't reachable"
  if docker info 2>&1 | grep -qi "permission denied"; then
    hint "Your user can't use the Docker socket: sudo usermod -aG docker \"\$USER\", then start a new login shell"
    if ((wsl)); then hint "(on WSL2: run 'wsl --shutdown' in PowerShell, then reopen the terminal)"; fi
  elif [[ $os == Darwin ]]; then
    hint "Start Docker Desktop"
  elif ((wsl)); then
    hint "Docker Desktop: start it on Windows; check Settings > Resources > WSL integration is on for this distro" \
         "Docker Engine inside WSL: sudo service docker start"
  else
    hint "sudo systemctl start docker"
  fi
else
  docker_ok=1
  IFS='|' read -r dver dos dcpu dmem <<<"$info"
  pass "Docker $dver ($dos), daemon reachable"
fi

if command -v docker >/dev/null; then
  if cv=$(docker compose version --short 2>/dev/null); then
    cv=${cv#v}
    if version_at_least 2.0 "$cv"; then pass "docker compose $cv"; else fail "docker compose $cv: need v2 or later"; fi
  else
    fail "docker compose (the v2 plugin) not found"
    command -v docker-compose >/dev/null && hint "You have the old standalone docker-compose (v1); the scripts use 'docker compose'"
    if [[ $pkg == apt && $wsl == 0 ]]; then
      hint "sudo apt-get install -y docker-compose-plugin   (from Docker's apt repository)"
    else
      hint "Docker Desktop includes it; for Docker Engine see https://docs.docker.com/compose/install/linux/"
    fi
  fi
fi

if ((docker_ok)); then
  gib=$(awk -v b="$dmem" 'BEGIN { printf "%.1f", b / 1073741824 }')
  if ((dcpu >= 4 && dmem >= 5905580032)); then # 5.5 GiB: a VM given "6 GB" reports a little less
    pass "Docker resources: $dcpu CPUs, $gib GiB RAM"
  else
    soft "Docker resources: $dcpu CPUs, $gib GiB RAM; the demo wants about 4 CPUs and 6 GB"
    if ((wsl)); then
      hint "WSL2: raise memory= and processors= under [wsl2] in %UserProfile%\\.wslconfig, then wsl --shutdown"
    elif [[ $os == Darwin ]]; then
      hint "Docker Desktop: Settings > Resources"
    fi
  fi
fi

# ── Host ports ───────────────────────────────────────────────────────────────────────────────────────────────
section "Host ports (from .env)"
[[ -f .env ]] || soft "No .env file: using the default ports"

# Ports published by this demo's own containers count as fine: the demo is simply running.
stack_ports=" "
if ((docker_ok)); then
  stack_ports=" $(docker compose ps --format '{{.Ports}}' 2>/dev/null | grep -oE ':[0-9]+->' | tr -dc '0-9\n' | sort -u | tr '\n' ' ') "
fi
listening() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }
who_hint() {
  if [[ $os == Darwin ]]; then hint "See what has it: lsof -nP -iTCP:$1 -sTCP:LISTEN"; else hint "See what has it: ss -ltnp | grep ':$1 '"; fi
}

check_port() { # check_port PORT .ENV-VARIABLE DESCRIPTION
  local port=$1 var=$2 what=$3
  if [[ $stack_ports == *" $port "* ]]; then
    pass "$(cols "$port" "$what")used by this demo (it's running)"
  elif listening "$port"; then
    fail "$(cols "$port" "$what")in use by another program"
    hint "Set $var in .env to a free port"
    who_hint "$port"
  else
    pass "$(cols "$port" "$what")free"
  fi
}

check_range() { # check_range FROM TO DESCRIPTION: fixed in docker-compose.yml; Docker takes any free port in it
  local from=$1 to=$2 what=$3 busy=0 p
  for ((p = from; p <= to; p++)); do
    [[ $stack_ports != *" $p "* ]] && listening "$p" && busy=$((busy + 1))
  done
  if ((busy == 0)); then
    pass "$(cols "$from-$to" "$what")available"
  elif ((busy <= to - from)); then
    pass "$(cols "$from-$to" "$what")$busy in use by other programs; Docker uses a free one"
  else
    fail "$(cols "$from-$to" "$what")all in use by other programs"
    hint "Free one of them, or change this range under 'ports:' in docker-compose.yml"
  fi
}

check_port "$TEMPORAL_GRPC_PORT" TEMPORAL_GRPC_PORT "Temporal gRPC"
check_port "$TEMPORAL_UI_PORT" TEMPORAL_UI_PORT "Temporal Web UI"
check_port "$POSTGRES_PORT" POSTGRES_PORT "Postgres"
check_port "$MOCK_PORT" MOCK_PORT "Mock external services"
check_port "$CONSOLE_PORT" CONSOLE_PORT "Ops console"
check_range 19460 19463 "Orchestrator worker metrics"
check_range 19470 19474 "Payments worker metrics"

# ── Development ──────────────────────────────────────────────────────────────────────────────────────────────
section "Development (not needed for the demo: build, tests, debugging a worker)"

sdk=""
command -v dotnet >/dev/null && sdk=$(dotnet --list-sdks 2>/dev/null | awk '$1 ~ /^10\./ { v = $1 } END { print v }')
if [[ -n $sdk ]]; then
  pass ".NET SDK $sdk"
else
  dev_ready=0
  if command -v dotnet >/dev/null; then
    soft ".NET 10 SDK not found (installed: $(dotnet --list-sdks 2>/dev/null | awk '{ print $1 }' | paste -sd, - | sed 's/^$/none/'))"
  else
    soft ".NET SDK not found"
  fi
  if [[ $os == Darwin ]]; then
    hint "brew install --cask dotnet-sdk   (or https://dotnet.microsoft.com/download/dotnet/10.0)"
  else
    hint "curl -fsSL https://dot.net/v1/dotnet-install.sh | bash -s -- --channel 10.0" \
         "then add to ~/.bashrc: export DOTNET_ROOT=\$HOME/.dotnet PATH=\$HOME/.dotnet:\$PATH" \
         "(or a package: https://learn.microsoft.com/dotnet/core/install/linux)"
  fi
fi

if command -v temporal >/dev/null; then
  pass "temporal CLI $(temporal --version 2>/dev/null | awk '{ print $3 }'): the tests use it as their dev server"
else
  note "temporal CLI not on PATH: the tests download a Temporal dev server on first run (needs internet)"
  hint "Optional: brew install temporal   or   curl -sSf https://temporal.download/cli.sh | sh"
fi

# ── Summary ──────────────────────────────────────────────────────────────────────────────────────────────────
section "Summary"
if ((problems > 0)); then
  printf '  \033[31m✘\033[0m Demo: fix the %d problem(s) marked ✘ above, then run scripts/doctor.sh again.\n' "$problems"
elif [[ $stack_ports == *" $CONSOLE_PORT "* ]]; then
  pass "Demo: ready, and already running. Next: scripts/demo.sh status"
else
  pass "Demo: ready. Next: scripts/demo.sh up"
fi
if ((dev_ready)); then
  pass "Development: ready. Next: dotnet test tests/TollProcessing.Tests"
else
  soft "Development: install the .NET 10 SDK to build, run the tests or debug a worker (the demo doesn't need it)"
fi
exit $((problems > 0 ? 1 : 0))
