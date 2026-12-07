# ============================================================
#  ЛР7 — JWT + API Gateway + RBAC + Rate Limiting
#  Демонстрация всех обязательных сценариев.
#  Запуск:  powershell -ExecutionPolicy Bypass -File .\demo_lr7.ps1
# ============================================================

$ErrorActionPreference = "Stop"
$Base = "http://localhost"

function Call-Api {
    param(
        [string]$Method,
        [string]$Path,
        [string]$Token,
        [string]$Json
    )
    $curlArgs = @("-s", "-w", "`n%{http_code}", "-X", $Method, "$Base$Path")
    if ($Token) { $curlArgs += @("-H", "Authorization: Bearer $Token") }

    $tmpFile = $null
    if ($Json) {
        # PowerShell 5.1 портит кавычки в аргументах native-процессов,
        # поэтому тело передаём через временный файл в UTF-8 без BOM.
        $tmpFile = [System.IO.Path]::GetTempFileName()
        [System.IO.File]::WriteAllText($tmpFile, $Json, (New-Object System.Text.UTF8Encoding($false)))
        $curlArgs += @("-H", "Content-Type: application/json", "--data-binary", "@$tmpFile")
    }

    $raw = & curl.exe @curlArgs
    if ($tmpFile -and (Test-Path $tmpFile)) { Remove-Item $tmpFile -Force }
    $lines = $raw -split "`n"
    $code = $lines[-1].Trim()
    $body = (($lines[0..($lines.Count - 2)]) -join "`n").Trim()
    return [pscustomobject]@{ Code = $code; Body = $body }
}

function Show-Step {
    param([string]$Title, $Result, [string]$Note)
    $color = if ($Result.Code -match "^2") { "Green" } elseif ($Result.Code -match "^4") { "Red" } else { "Yellow" }
    Write-Host ""
    Write-Host ("== " + $Title) -ForegroundColor Cyan
    Write-Host ("   HTTP " + $Result.Code) -ForegroundColor $color
    if ($Note) { Write-Host ("   " + $Note) -ForegroundColor DarkGray }
    if ($Result.Body) { Write-Host ("   " + $Result.Body) }
}

function Wait-Gateway {
    # docker restart возвращается после запуска контейнера;
    # даём uvicorn время поднять приложение.
    Start-Sleep -Seconds 6
    $running = (& docker inspect -f "{{.State.Running}}" api-gateway 2>$null)
    return ($running -eq "true")
}

$suffix = -join ((48..57) + (97..122) | Get-Random -Count 6 | ForEach-Object { [char]$_ })
$userEmail = "user$suffix@lab.local"
$adminEmail = "admin$suffix@lab.local"
$password = "student123"

Write-Host "==================================================" -ForegroundColor White
Write-Host " ЛР7: JWT, RBAC, Rate Limiting" -ForegroundColor White
Write-Host " Пользователь: $userEmail" -ForegroundColor Gray
Write-Host " Админ:        $adminEmail" -ForegroundColor Gray
Write-Host "==================================================" -ForegroundColor White

# ---------- 1. Регистрация ----------
Show-Step "1. Регистрация user" (Call-Api POST "/api/auth/register" $null `
    "{`"email`":`"$userEmail`",`"password`":`"$password`",`"role`":`"user`"}") `
    "пароль хранится только как bcrypt-хеш"

Show-Step "2. Регистрация admin" (Call-Api POST "/api/auth/register" $null `
    "{`"email`":`"$adminEmail`",`"password`":`"$password`",`"role`":`"admin`"}")

# ---------- 2. Логин ----------
$userLogin = Call-Api POST "/api/auth/login" $null "{`"email`":`"$userEmail`",`"password`":`"$password`"}"
Show-Step "3. Логин user -> JWT" $userLogin
$userToken = ($userLogin.Body | ConvertFrom-Json).access_token
if (-not $userToken) { throw "Не удалось получить JWT пользователя: $($userLogin.Body)" }

$adminLogin = Call-Api POST "/api/auth/login" $null "{`"email`":`"$adminEmail`",`"password`":`"$password`"}"
Show-Step "4. Логин admin -> JWT" $adminLogin
$adminToken = ($adminLogin.Body | ConvertFrom-Json).access_token
if (-not $adminToken) { throw "Не удалось получить JWT админа: $($adminLogin.Body)" }

# ---------- 3. Декодированный payload ----------
Write-Host ""
Write-Host "== 5. Декодированный payload JWT (user)" -ForegroundColor Cyan
$payloadJson = $userToken.Split(".")[1]
$pad = 4 - ($payloadJson.Length % 4)
if ($pad -ne 4) { $payloadJson += ("=" * $pad) }
$payloadJson = $payloadJson.Replace("-", "+").Replace("_", "/")
$payload = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($payloadJson))
Write-Host ("   " + $payload)

# ---------- 4. Защита от невалидных токенов ----------
Show-Step "6. GET /api/catalog/products без токена" `
    (Call-Api GET "/api/catalog/products?limit=1") "ожидается 401"

Show-Step "7. GET /api/catalog/products с поддельным токеном" `
    (Call-Api GET "/api/catalog/products?limit=1" `
        "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJoYWNrZXIiLCJyb2xlIjoiYWRtaW4ifQ.forged") `
    "ожидается 401"

# ---------- 5. RBAC ----------
Show-Step "8. user создаёт товар" `
    (Call-Api POST "/api/catalog/products" $userToken "{`"name`":`"Forbidden item`",`"price`":100}") `
    "ожидается 403 Forbidden"

Show-Step "9. admin создаёт товар" `
    (Call-Api POST "/api/catalog/products" $adminToken "{`"name`":`"Product-$suffix`",`"price`":1999}") `
    "ожидается 201 Created"

# ---------- 6. Заголовки X-User-* от Gateway ----------
Show-Step "10. GET /api/auth/me (admin)" `
    (Call-Api GET "/api/auth/me" $adminToken) `
    "сервис видит X-User-Id / X-User-Role от шлюза"

# ---------- 7. Rate limiting ----------
Write-Host ""
Write-Host "== 11. Rate limiting: сброс счётчиков (рестарт шлюза)" -ForegroundColor Cyan
docker restart api-gateway | Out-Null
if (-not (Wait-Gateway)) { throw "API Gateway не поднялся" }
Write-Host "   шлюз перезапущен" -ForegroundColor DarkGray

$limit = 0
$first429 = 0
for ($i = 1; $i -le 110; $i++) {
    $r = Call-Api GET "/api/catalog/products?limit=1" $adminToken
    if ($r.Code -eq "429") { $first429 = $i; break }
    $limit = $i
}

Write-Host ""
Write-Host ("   429 получен на запросе №" + $first429) -ForegroundColor Red
Write-Host "   Заголовки последнего ответа:" -ForegroundColor DarkGray
& curl.exe -s -D - -o NUL -H "Authorization: Bearer $adminToken" "$Base/api/catalog/products?limit=1" |
    Select-String -Pattern "HTTP/|X-RateLimit|Retry-After"

# ---------- 8. Строгий лимит логина ----------
Write-Host ""
Write-Host "== 12. Строгий лимит /auth/login: 5 попыток за 15 минут" -ForegroundColor Cyan
for ($i = 1; $i -le 6; $i++) {
    $r = Call-Api POST "/api/auth/login" $null "{`"email`":`"$userEmail`",`"password`":`"wrong`"}"
    Write-Host ("   попытка " + $i + ": HTTP " + $r.Code) -ForegroundColor $(if ($r.Code -eq "429") { "Red" } else { "Yellow" })
}

Write-Host ""
Write-Host "==================================================" -ForegroundColor White
Write-Host " Демонстрация завершена." -ForegroundColor White
Write-Host " Для сброса лимитов: docker restart api-gateway" -ForegroundColor Gray
Write-Host "==================================================" -ForegroundColor White
