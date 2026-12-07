#!/usr/bin/env bash
# ============================================================
#  ЛР7 — JWT + API Gateway + RBAC + Rate Limiting
#  Демонстрация всех обязательных сценариев (bash + curl).
#  Запуск:  ./demo_lr7.sh
# ============================================================
set -uo pipefail

BASE="http://localhost"
GREEN='\033[0;32m'; RED='\033[0;31m'; YELLOW='\033[0;33m'
CYAN='\033[0;36m'; GRAY='\033[0;90m'; BOLD='\033[1m'; NC='\033[0m'

# call METHOD PATH [TOKEN] [JSON] -> body\n<code>
call() {
  local method="$1" path="$2" token="${3:-}" json="${4:-}"
  local args=(-s -w '\n%{http_code}' -X "$method" "$BASE$path")
  [ -n "$token" ] && args+=(-H "Authorization: Bearer $token")
  [ -n "$json" ] && args+=(-H "Content-Type: application/json" --data-binary "$json")
  curl "${args[@]}"
}

body_of() { printf '%s' "$1" | sed '$d'; }
code_of() { printf '%s' "$1" | tail -n1 | tr -d '\r'; }

show_step() {
  local title="$1" raw="$2" note="${3:-}"
  local code; code="$(code_of "$raw")"
  local color="$YELLOW"
  case "$code" in 2*) color="$GREEN";; 4*) color="$RED";; esac
  echo
  echo -e "${CYAN}== ${title}${NC}"
  echo -e "   HTTP ${color}${code}${NC}"
  [ -n "$note" ] && echo -e "   ${GRAY}${note}${NC}"
  echo "   $(body_of "$raw")"
}

json_token() { printf '%s' "$1" | sed -n 's/.*"access_token":"\([^"]*\)".*/\1/p'; }

wait_gateway() {
  sleep 6
  docker inspect -f '{{.State.Running}}' api-gateway 2>/dev/null | grep -q true
}

suffix="$(date +%s | tail -c 7)"
user_email="user${suffix}@lab.local"
admin_email="admin${suffix}@lab.local"
password="student123"

echo -e "${BOLD}==================================================${NC}"
echo -e "${BOLD} ЛР7: JWT, RBAC, Rate Limiting${NC}"
echo -e "${GRAY} Пользователь: ${user_email}${NC}"
echo -e "${GRAY} Админ:        ${admin_email}${NC}"
echo -e "${BOLD}==================================================${NC}"

# ---------- 1. Регистрация ----------
show_step "1. Регистрация user" \
  "$(call POST /api/auth/register '' "{\"email\":\"$user_email\",\"password\":\"$password\",\"role\":\"user\"}")" \
  "пароль хранится только как bcrypt-хеш"

show_step "2. Регистрация admin" \
  "$(call POST /api/auth/register '' "{\"email\":\"$admin_email\",\"password\":\"$password\",\"role\":\"admin\"}")"

# ---------- 2. Логин ----------
user_login="$(call POST /api/auth/login '' "{\"email\":\"$user_email\",\"password\":\"$password\"}")"
show_step "3. Логин user -> JWT" "$user_login"
user_token="$(json_token "$(body_of "$user_login")")"

admin_login="$(call POST /api/auth/login '' "{\"email\":\"$admin_email\",\"password\":\"$password\"}")"
show_step "4. Логин admin -> JWT" "$admin_login"
admin_token="$(json_token "$(body_of "$admin_login")")"

[ -n "$user_token" ] || { echo -e "${RED}Не удалось получить JWT user${NC}"; exit 1; }
[ -n "$admin_token" ] || { echo -e "${RED}Не удалось получить JWT admin${NC}"; exit 1; }

# ---------- 3. Декодированный payload ----------
echo
echo -e "${CYAN}== 5. Декодированный payload JWT (user)${NC}"
payload="$(printf '%s' "$user_token" | cut -d. -f2)"
pad=$(( (4 - ${#payload} % 4) % 4 ))
padded="$payload"
[ "$pad" -gt 0 ] && padded="$payload$(printf '=%.0s' $(seq 1 "$pad"))"
printf '%s' "$padded" | tr '_-' '/+' | base64 -d 2>/dev/null; echo

# ---------- 4. Защита от невалидных токенов ----------
show_step "6. GET /api/catalog/products без токена" \
  "$(call GET '/api/catalog/products?limit=1')" "ожидается 401"

show_step "7. GET /api/catalog/products с поддельным токеном" \
  "$(call GET '/api/catalog/products?limit=1' 'eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJoYWNrZXIiLCJyb2xlIjoiYWRtaW4ifQ.forged')" \
  "ожидается 401"

# Токен с КОРРЕКТНОЙ подписью, но истёкшим сроком действия.
# Подпись считается тем же секретом, что и у Auth-сервиса (из .env).
b64url() { openssl base64 -A | tr '+/' '-_' | tr -d '='; }
JWT_SECRET="$(grep -E '^JWT_SECRET=' .env | head -1 | cut -d= -f2- | tr -d '\r')"
ovh="$(printf '%s' '{"alg":"HS256","typ":"JWT"}' | b64url)"
ovp="$(printf '%s' '{"sub":"expired-user","email":"expired@lab.local","role":"admin","iat":1000000000,"exp":1000000001}' | b64url)"
ovs="$(printf '%s' "$ovh.$ovp" | openssl dgst -sha256 -binary -hmac "$JWT_SECRET" | b64url)"
expired_token="$ovh.$ovp.$ovs"

show_step "7b. GET /api/catalog/products с просроченным токеном" \
  "$(call GET '/api/catalog/products?limit=1' "$expired_token")" \
  "подпись верна, но exp в прошлом — ожидается 401 Token expired"

# ---------- 5. RBAC ----------
show_step "8. user создаёт товар" \
  "$(call POST /api/catalog/products "$user_token" '{"name":"Forbidden item","price":100}')" \
  "ожидается 403 Forbidden"

show_step "9. admin создаёт товар" \
  "$(call POST /api/catalog/products "$admin_token" "{\"name\":\"Product-$suffix\",\"price\":1999}")" \
  "ожидается 201 Created"

# ---------- 6. Заголовки X-User-* от Gateway ----------
show_step "10. GET /api/auth/me (admin)" \
  "$(call GET /api/auth/me "$admin_token")" \
  "сервис видит X-User-Id / X-User-Role от шлюза"

# ---------- 7. Rate limiting ----------
echo
echo -e "${CYAN}== 11. Rate limiting: сброс счётчиков (рестарт шлюза)${NC}"
docker restart api-gateway >/dev/null
wait_gateway || { echo -e "${RED}API Gateway не поднялся${NC}"; exit 1; }
echo -e "   ${GRAY}шлюз перезапущен${NC}"

first429=0
for i in $(seq 1 110); do
  code="$(code_of "$(call GET '/api/catalog/products?limit=1' "$admin_token")")"
  if [ "$code" = "429" ]; then first429=$i; break; fi
done

echo
echo -e "   ${RED}429 получен на запросе №${first429}${NC}"
echo -e "   ${GRAY}Заголовки ответа:${NC}"
curl -s -D - -o /dev/null -H "Authorization: Bearer $admin_token" \
  "$BASE/api/catalog/products?limit=1" | grep -iE 'HTTP/|x-ratelimit|retry-after'

# ---------- 8. Строгий лимит логина ----------
echo
echo -e "${CYAN}== 12. Строгий лимит /auth/login: 5 попыток за 15 минут${NC}"
for i in $(seq 1 6); do
  code="$(code_of "$(call POST /api/auth/login '' "{\"email\":\"$user_email\",\"password\":\"wrong\"}")")"
  if [ "$code" = "429" ]; then
    echo -e "   попытка $i: HTTP ${RED}${code}${NC}"
  else
    echo -e "   попытка $i: HTTP ${YELLOW}${code}${NC}"
  fi
done

echo
echo -e "${BOLD}==================================================${NC}"
echo -e "${BOLD} Демонстрация завершена.${NC}"
echo -e "${GRAY} Сброс лимитов: docker restart api-gateway${NC}"
echo -e "${BOLD}==================================================${NC}"
