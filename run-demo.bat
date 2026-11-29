@echo off
setlocal
pushd "%~dp0" || exit /b 1

set "PYTHON_CMD=python"
python --version >nul 2>&1
if errorlevel 1 (
    set "PYTHON_CMD=py -3"
    py -3 --version >nul 2>&1
    if errorlevel 1 goto python_missing
)

if /i "%~1"=="--preview" goto preview
where docker >nul 2>&1
if errorlevel 1 goto preview

docker version --format "{{.Server.Version}}" >nul 2>&1
if errorlevel 1 (
    echo Starting Docker Desktop...
    docker desktop start --timeout 120
    docker version --format "{{.Server.Version}}"
    if errorlevel 1 goto preview
)

docker compose up -d --build
if errorlevel 1 (
    docker version --format "{{.Server.Version}}" >nul 2>&1
    if errorlevel 1 goto preview
    goto failed
)
docker compose ps
if errorlevel 1 goto failed
%PYTHON_CMD% demo.py
if errorlevel 1 goto failed

echo.
echo Demo complete. Containers are still running.
popd
pause
exit /b 0

:preview
echo.
%PYTHON_CMD% demo.py --preview
if errorlevel 1 goto failed
popd
pause
exit /b 0

:python_missing
echo Python 3 was not found. Install Python and reopen this file.

:failed
echo.
echo Demo failed. See the output above.
popd
pause
exit /b 1
