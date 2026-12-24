@echo off
rem Codzienna prognoza ryzyka na żywo (H8, test w przód). Uruchamiane z Harmonogramu zadań Windows
rem ok. 01:20 czasu polskiego (00:20 UTC zimą), czyli zaraz po zamknięciu dnia UTC.
rem Rejestracja zadania (jednorazowo, z katalogu repo):
rem   schtasks /Create /TN "BTC prognoza ryzyka" /TR "\"%CD%\src\live\run_daily.cmd\"" /SC DAILY /ST 01:20
rem Usunięcie zadania:
rem   schtasks /Delete /TN "BTC prognoza ryzyka" /F
cd /d "%~dp0\..\.."
set PYTHONIOENCODING=utf-8
"C:\Users\jkbul\AppData\Local\Programs\Python\Python311\python.exe" -W ignore -m src.live.forecast --update >> reports\live\run.log 2>&1
