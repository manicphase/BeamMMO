@echo off
setlocal
cd /d "%~dp0"
rem Usage: BeamMMO.cmd [--no-browser]   (do not open the dashboard in a browser)
set "EXTRA="
if /i "%~1"=="--no-browser" set "EXTRA=--no-browser"
echo.
echo  BeamMMO v0.3.5_standalone
echo  ---------------
echo  Leave the seed blank to join the public swarm and relay for others.
echo  Or paste a host seed (host:port) if Mainline DHT is blocked.
echo  To stop: the Quit button on the dashboard, or Ctrl+C here.
echo.
set /p "SEED=Host seed (blank = host): "
echo.
if "%SEED%"=="" (
  echo Starting host...
  beam-p2p-agent.exe --host --port 30814 --web-port 8420 --verbose %EXTRA%
) else (
  echo Joining %SEED% ...
  beam-p2p-agent.exe --seed "%SEED%" --port 30814 --web-port 8420 --verbose %EXTRA%
)
echo.
echo Agent stopped. Press any key to close.
pause >nul
