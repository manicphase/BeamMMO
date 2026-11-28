@echo off
setlocal
cd /d "%~dp0"
set "NAME=%USERNAME%"
echo.
echo  BeamMMO v0.0.2
echo  ---------------
echo  Leave the seed blank to HOST the default Italy lobby.
echo  Or paste a host seed (host:port) to JOIN a friend.
echo.
set /p "SEED=Host seed (blank = host): "
echo.
if "%SEED%"=="" (
  echo Starting host...
  beam-p2p-agent.exe --host --name "%NAME%" --key italy --map /levels/italy/info.json --port 30814 --p2p-port 41255 --p2p-udp-port 59076 --web-port 8420 --verbose
) else (
  echo Joining %SEED% ...
  beam-p2p-agent.exe --name "%NAME%" --key italy --map /levels/italy/info.json --seed "%SEED%" --port 30814 --p2p-port 0 --p2p-udp-port 0 --web-port 8420 --no-port-forward --verbose
)
echo.
echo Agent stopped. Press any key to close.
pause >nul
