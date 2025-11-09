@echo off
:: =====================================================
:: Dagit auto-reload launcher for Inventory_ETL project
:: =====================================================

REM ✅ اضبط مسار تخزين Dagster instance
set DAGSTER_HOME=D:\dagster_home

REM ✅ انتقل إلى مجلد المشروع
cd /d D:\Inventory_ETL\dagster_project

REM ✅ شغّل Dagit مع Auto Reload
python -m dagster dev -f D:\Inventory_ETL\dagster_project\repository.py --watch --port 3000

pause
