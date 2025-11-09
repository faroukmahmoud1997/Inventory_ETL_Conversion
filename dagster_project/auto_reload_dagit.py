import os
import time
import subprocess
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler

# 🧱 إعداد المسارات
DAGSTER_HOME = "D:/dagster_home"
PROJECT_PATH = "D:/Inventory_ETL/dagster_project/repository.py"

class ReloadHandler(FileSystemEventHandler):
    def on_modified(self, event):
        if event.src_path.endswith(".py"):
            print("🔁 Detected code change — restarting Dagit...")
            os.system("taskkill /F /IM python.exe >nul 2>&1")
            subprocess.Popen([
                "python",
                "-m",
                "dagster",
                "dev",
                "-f",
                PROJECT_PATH,
                "--port",
                "3000"
            ])

if __name__ == "__main__":
    os.environ["DAGSTER_HOME"] = DAGSTER_HOME
    subprocess.Popen([
        "python",
        "-m",
        "dagster",
        "dev",
        "-f",
        PROJECT_PATH,
        "--port",
        "3000"
    ])
    event_handler = ReloadHandler()
    observer = Observer()
    observer.schedule(event_handler, path=os.path.dirname(PROJECT_PATH), recursive=True)
    observer.start()
    print("👀 Watching for code changes in:", os.path.dirname(PROJECT_PATH))
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        observer.stop()
    observer.join()
