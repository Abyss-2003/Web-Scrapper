@echo off
rem Start the pipeline (control plane + local workers + live dashboard).
rem   run_pipeline                       topics from pipeline.json
rem   run_pipeline --topics "NEET" "Dhoni"      X, Instagram and Reddit (enabled in pipeline.json)
rem   run_pipeline --topics-file topics.txt    every topic in a file, one per line
rem   run_pipeline --topics "NEET" --only x    one platform only
rem   run_pipeline --resume              continue the latest run
rem   run_pipeline demo                  simulated collectors with injected faults
setlocal
cd /d "%~dp0"
set "PY=%~dp0.venv\Scripts\python.exe"
if not exist "%PY%" set "PY=python"
if /I "%~1"=="demo" goto demo
"%PY%" -m pipeline up %*
goto :eof

:demo
shift
"%PY%" -m pipeline demo %1 %2 %3 %4 %5 %6 %7 %8 %9
