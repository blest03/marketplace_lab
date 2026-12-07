# Демонстрация ЛР6: CQRS + Event Sourcing
# Запуск: powershell -NoProfile -ExecutionPolicy Bypass -File .\demo_lr6.ps1

$ErrorActionPreference = "Stop"
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$OutputEncoding = [System.Text.Encoding]::UTF8
$es  = "http://localhost/api/es"
$ana = "http://localhost/api/analytics"

function Section($title) {
    Write-Host ""
    Write-Host ("=== " + $title + " ===") -ForegroundColor Cyan
}

Section "1. WRITE SIDE: создание заказа (команда)"
$body = '{"userId":"defense-user","items":[{"productId":1,"quantity":2}],"totalAmount":3000}'
$created = Invoke-RestMethod -Method Post -Uri "$es/orders" -ContentType "application/json" -Body $body
$oid = $created.orderId
Write-Host ("POST /orders -> orderId=" + $oid + " status=" + $created.status + " version=" + $created.version)
Write-Host "Команда не записала статус — она добавила событие OrderCreated в Event Store."

Section "2. EVENT STORE: журнал событий"
$events = Invoke-RestMethod "$es/orders/$oid/events"
Write-Host ("count=" + $events.count + " (поля: eventId, orderId, eventType, payload, timestamp, version)")
$events.events | ForEach-Object {
    Write-Host ("  " + $_.eventType + " v" + $_.version + "  eventId=" + $_.eventId)
}

Section "3. READ SIDE: read-модель (асинхронная проекция)"
Start-Sleep -Seconds 2
$rm = Invoke-RestMethod "$es/orders/$oid"
Write-Host ("GET /orders/" + $oid + " -> status=" + $rm.data.status + " version=" + $rm.data.version)
Write-Host "Данные прочитаны из read-модели, а не из Event Store."

Section "4. КОМАНДЫ: оплата, затем отмена"
$pay = Invoke-RestMethod -Method Post -Uri "$es/orders/$oid/pay"
Write-Host ("POST /pay    -> " + $pay.status + " v" + $pay.version)
$cancel = Invoke-RestMethod -Method Post -Uri "$es/orders/$oid/cancel?reason=defense"
Write-Host ("POST /cancel -> " + $cancel.status + " v" + $cancel.version)

Section "5. REHYDRATION: состояние восстановлено из событий"
Start-Sleep -Seconds 2
$state = Invoke-RestMethod "$es/orders/$oid/state"
Write-Host ("GET /state -> " + ($state | ConvertTo-Json -Compress))
$events = Invoke-RestMethod "$es/orders/$oid/events"
Write-Host ("Журнал: " + (($events.events | ForEach-Object { $_.eventType + "@v" + $_.version }) -join " -> "))

Section "6. БИЗНЕС-ПРАВИЛО: нельзя оплатить отменённый заказ"
try {
    Invoke-RestMethod -Method Post -Uri "$es/orders/$oid/pay" -ErrorAction Stop | Out-Null
    Write-Host "ОШИБКА: повторная оплата прошла"
} catch {
    Write-Host ("Повторная оплата -> HTTP " + $_.Exception.Response.StatusCode.value__ + " (ожидается 400)")
}
$after = Invoke-RestMethod "$es/orders/$oid/events"
Write-Host ("Событий после отклонённой команды: " + $after.count + " — новое событие НЕ создано")

Section "7. ANALYTICS: отдельный сервис читает Kafka"
Start-Sleep -Seconds 2
$summary = Invoke-RestMethod "$ana/summary"
Write-Host ($summary | ConvertTo-Json -Depth 5 -Compress)

Section "8. СОСТОЯНИЕ СЕРВИСОВ"
Write-Host ("ES health -> " + (Invoke-RestMethod "$es/health" | ConvertTo-Json -Compress))
Write-Host "Kafka UI -> http://localhost:8090 (topic orders-events)"
Write-Host "Swagger  -> http://localhost/api/es/docs"
