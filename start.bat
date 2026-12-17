@echo off
rem Собирает и запускает весь стек. Лог: logs\start.log
cd /d "%~dp0"
echo Building and starting TicketFlow... (log: logs\start.log)
docker compose build booking-1 > logs\start.log 2>&1
docker compose up -d >> logs\start.log 2>&1
echo EXIT=%errorlevel% >> logs\start.log
docker compose ps -a >> logs\start.log 2>&1
echo Done. You can close this window.
timeout /t 5 >nul
