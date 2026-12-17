@echo off
rem Загружает проект в https://github.com/Aidarkhan-hub/ticketflow
cd /d "%~dp0"
where git >nul 2>&1 || (echo Git is not installed: https://git-scm.com/download/win & pause & exit /b 1)
if not exist .git git init -b main
git config user.name >nul 2>&1 || git config user.name "Aidarkhan-hub"
git config user.email >nul 2>&1 || git config user.email "Aidarkhan-hub@users.noreply.github.com"
git add .
git commit -m "TicketFlow: high-load ticket booking system (final exam)"
git branch -M main
git remote remove origin >nul 2>&1
git remote add origin https://github.com/Aidarkhan-hub/ticketflow.git
git push -u origin main
echo.
echo Done: https://github.com/Aidarkhan-hub/ticketflow
pause
