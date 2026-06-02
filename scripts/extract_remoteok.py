import requests
import pandas as pd
from pathlib import Path

RAW_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"
RAW_DIR.mkdir(parents=True, exist_ok=True)

headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'}


def get_remoteok():
    print("Fetching RemoteOK...")
    try:
        url = "https://remoteok.com/api"
        res = requests.get(url, headers=headers, timeout=20).json()
        jobs = res[1:] if isinstance(res, list) else []
        df = pd.DataFrame(jobs)
        output_path = RAW_DIR / "raw_remoteok_jobs.csv"
        df.to_csv(output_path, index=False)
        print(f"Saved {len(df)} jobs to {output_path.name}")
    except Exception as e:
        print(f"Error on RemoteOK: {e}")


if __name__ == "__main__":
    get_remoteok()
