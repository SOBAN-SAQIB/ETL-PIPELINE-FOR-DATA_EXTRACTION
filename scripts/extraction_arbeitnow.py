import requests
import pandas as pd
import time
from pathlib import Path

RAW_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"
RAW_DIR.mkdir(parents=True, exist_ok=True)

headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'}


def get_arbeitnow(pages=13):
    all_jobs = []
    print(f"Fetching {pages} pages from Arbeitnow...")
    for page in range(1, pages + 1):
        try:
            url = f"https://www.arbeitnow.com/api/job-board-api?page={page}"
            res = requests.get(url, headers=headers, timeout=20).json()
            jobs = res.get('data', [])
            if not jobs:
                break
            all_jobs.extend(jobs)
            time.sleep(1)
        except Exception as e:
            print(f"Error on Arbeitnow page {page}: {e}")
            break

    df = pd.DataFrame(all_jobs)
    output_path = RAW_DIR / "raw_arbeitnow_jobs.csv"
    df.to_csv(output_path, index=False)
    print(f"Saved {len(df)} jobs to {output_path.name}")


if __name__ == "__main__":
    get_arbeitnow()
