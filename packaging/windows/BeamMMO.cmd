@echo off
setlocal
cd /d "%~dp0"
echo.
echo  BeamMMO v0.3.3_standalone
echo  ---------------
echo  Leave the seed blank to join the public swarm and relay for others.
echo  Or paste a host seed (host:port) if Mainline DHT is blocked.
echo.
set /p "SEED=Host seed (blank = host): "
echo.
if "%SEED%"=="" (
  echo Starting host...
  beam-p2p-agent.exe --host --port 30814 --web-port 8420 --verbose
) else (
  echo Joining %SEED% ...
  beam-p2p-agent.exe --seed "%SEED%" --port 30814 --web-port 8420 --verbose
)
echo.
echo Agent stopped. Press any key to close.
pause >nul
