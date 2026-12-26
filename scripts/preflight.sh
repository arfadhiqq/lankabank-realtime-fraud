#!/usr/bin/env bash
# Run BEFORE `make up` in Project 2:  bash scripts/preflight.sh
ok()   { printf "  \033[32m[OK]\033[0m   %s\n" "$1"; }
bad()  { printf "  \033[31m[STOP]\033[0m %s\n" "$1"; }
info() { printf "  \033[36m[INFO]\033[0m %s\n" "$1"; }

echo "== Memory =="
total=$(free -g | awk '/Mem:/{print $2}'); avail=$(free -g | awk '/Mem:/{print $7}')
info "WSL RAM total ${total} GB, available ${avail} GB"
[ "$avail" -ge 4 ] && ok "enough free RAM for the stack (~3 GB)" || bad "less than 4 GB free: stop other containers / apps first"

echo; echo "== Running containers (should be none from other projects) =="
running=$(docker ps --format '{{.Names}}' | grep -v '^rt-' || true)
if [ -z "$running" ]; then ok "no other containers running"; else bad "still running: $(echo $running | tr '\n' ' ')  ->  stop them (make down in that project)"; fi

echo; echo "== Ports Project 2 needs =="
for p in 5434 9092 9093 8083 8085 3001; do
  if ss -ltn 2>/dev/null | grep -q ":$p "; then bad "port $p in use: $(ss -ltnp 2>/dev/null | grep ":$p " | head -1 | awk '{print $NF}')"; else ok "port $p free"; fi
done

echo; echo "== Images (pulled once, reused) =="
for img in postgres:16 apache/kafka:4.0.0 quay.io/debezium/connect:3.1 provectuslabs/kafka-ui:latest; do
  if docker image inspect "$img" >/dev/null 2>&1; then ok "$img"; else info "$img not pulled yet (make up will pull it)"; fi
done

echo; echo "== Disk =="
info "free: $(df -h ~ | awk 'NR==2{print $4}')"
