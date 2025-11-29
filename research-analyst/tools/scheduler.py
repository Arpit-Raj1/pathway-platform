# scheduler.py
import subprocess
import time
from datetime import datetime
import os

COMPANIES = ["INFOSYS", "TCS", "RELIANCE", "WIPRO", "HDFC"]
NEWS_INTERVAL = 60 * 30
FILINGS_INTERVAL = 60 * 60 * 2
last_news_run = 0
last_filings_run = 0


def run_script(script_name, company):
    print(f"\n[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Running: {script_name} for {company}")
    try:
        subprocess.run(
            ["python3", script_name],
            check=True,
            env={**dict(**os.environ), "QUERY": company}  # passing company name as env var
        )
        print(f"[{datetime.now().strftime('%H:%M:%S')}]Completed: {script_name} for {company}")
    except subprocess.CalledProcessError as e:
        print(f"[{datetime.now().strftime('%H:%M:%S')}]Failed: {script_name} for {company}\nError: {e}")

if __name__ == "__main__":
    print("Scheduler started")

    while True:
        now = time.time()

        # running news scraper every 30 min
        if now - last_news_run > NEWS_INTERVAL:
            for company in COMPANIES:
                run_script("scraper.py", company)
            last_news_run = now

        # running news scraper every 2 hrs
        if now - last_filings_run > FILINGS_INTERVAL:
            for company in COMPANIES:
                run_script("filings_scraper.py", company)
            last_filings_run = now

        time.sleep(60)
