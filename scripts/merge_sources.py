import pandas as pd
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent
RAW_DIR = ROOT_DIR.parent / "data" / "raw"
MERGED_DIR = ROOT_DIR.parent / "data" / "merged"
RAW_DIR.mkdir(parents=True, exist_ok=True)
MERGED_DIR.mkdir(parents=True, exist_ok=True)

MAP_ARBEITNOW = {
    'slug':         'job_id',
    'title':        'title',
    'company_name': 'company_name',
    'location':     'location_raw',
    'remote':       'remote_status',
    'job_types':    'job_type',
    'description':  'description',
    'created_at':   'publication_date',
    'url':          'job_url',
    'tags':         'tags_raw',
    'category':     'category_raw',
    'salary':       'salary_text_raw',
}

MAP_REMOTEOK = {
    'id':           'job_id',
    'position':     'title',
    'company':      'company_name',
    'location':     'location_raw',
    'description':  'description',
    'date':         'publication_date',
    'salary_min':   'salary_min_raw',
    'salary_max':   'salary_max_raw',
    'url':          'job_url',
    'tags':         'tags_raw',
}

MAP_HIMALAYAS = {
    'guid':                 'job_id',
    'title':                'title',
    'companyName':          'company_name',
    'locationRestrictions': 'location_raw',
    'description':          'description',
    'pubDate':              'publication_date',
    'applicationLink':      'job_url',
    'minSalary':            'salary_min_raw',
    'maxSalary':            'salary_max_raw',
    'categories':           'tags_raw',
    'salary':               'salary_text_raw',
    'currency':             'currency_raw',
}

MAP_REMOTEJOBS = {
    'id':           'job_id',
    'title':        'title',
    'company':      'company_name',
    'location':     'location_raw',
    'description':  'description',
    'posted_at':    'publication_date',
    'url':          'job_url',
    'salary_min':   'salary_min_raw',
    'salary_max':   'salary_max_raw',
    'tags':         'tags_raw',
    'job_type':     'job_type',
    'category':     'category_raw',
    'salary':       'salary_text_raw',
}

FINAL_COLUMNS = [
    'source',
    'job_id',
    'title',
    'company_name',
    'location_raw',
    'remote_status',
    'job_type',
    'category_raw',
    'tags_raw',
    'description',
    'publication_date',
    'job_url',
    'salary_text_raw',
    'salary_min_raw',
    'salary_max_raw',
    'currency_raw',
    'salary_min_usd',
    'salary_max_usd',
    'salary_mid_usd',
    'experience_years_min',
    'experience_years_max',
    'experience_bracket',
    'extracted_skills',
    'job_category_clean',
    'scrape_date',
]


def standardize_file(input_dir, file_name, mapping, source_name):
    path = Path(input_dir) / file_name
    
    # 1. Check if the file exists at all
    if not path.exists():
        print(f"  Warning: {file_name} not found. Skipping {source_name}.")
        return pd.DataFrame()

    # 2. Check if the file is completely empty (0 bytes)
    if path.stat().st_size == 0:
        print(f"  Warning: {file_name} is empty (0 bytes). Skipping {source_name}.")
        return pd.DataFrame()

    try:
        df = pd.read_csv(path, low_memory=False)
        
        # 3. Handle dataframes with headers but absolutely no rows
        if df.empty:
            print(f"  Warning: {file_name} contains no rows to merge. Skipping {source_name}.")
            return pd.DataFrame()

        df = df.rename(columns=mapping)
        df['source'] = source_name
        df['scrape_date'] = pd.Timestamp.now().strftime('%Y-%m-%d')

        for col in FINAL_COLUMNS:
            if col not in df.columns:
                df[col] = None

        return df[FINAL_COLUMNS]

    except pd.errors.EmptyDataError:
        print(f"  Warning: EmptyDataError on parsing {file_name}. Skipping {source_name}.")
        return pd.DataFrame()


# ============================================================================
# EXPORTED FUNCTION FOR AIRFLOW
# ============================================================================
def merge_raw_sources(input_dir, output_dir):
    """
    Called by Airflow Task: merge_raw_data
    """
    print(f"Starting standardisation and merging from {input_dir}...")

    df_arb = standardize_file(input_dir, "raw_arbeitnow_jobs.csv", MAP_ARBEITNOW, "Arbeitnow")
    df_rok = standardize_file(input_dir, "raw_remoteok_jobs.csv", MAP_REMOTEOK, "RemoteOK")
    df_him = standardize_file(input_dir, "raw_himalayas_jobs.csv", MAP_HIMALAYAS, "Himalayas")
    df_rj = standardize_file(input_dir, "raw_remotejobs_jobs.csv", MAP_REMOTEJOBS, "RemoteJobs.org")

    # Filter out empty dataframes from the list before concat
    dfs_to_concat = [df for df in [df_arb, df_rok, df_him, df_rj] if not df.empty]

    if not dfs_to_concat:
        print("❌ Error: All data sources returned empty. Cannot generate a merged dataset.")
        merged_df = pd.DataFrame(columns=FINAL_COLUMNS)
    else:
        merged_df = pd.concat(dfs_to_concat, ignore_index=True)
    
    # Ensure output directory structure exists
    out_dir_path = Path(output_dir)
    out_dir_path.mkdir(parents=True, exist_ok=True)
    
    output_file = out_dir_path / "merged_raw_jobs.csv"
    merged_df.to_csv(output_file, index=False)

    print("-" * 40)
    print(f"Done! Total rows merged : {len(merged_df)}")
    print(f"  Arbeitnow          : {len(df_arb)}")
    print(f"  RemoteOK           : {len(df_rok)}")
    print(f"  Himalayas          : {len(df_him)}")
    print(f"  RemoteJobs         : {len(df_rj)}")
    print(f"Saved to             : {output_file}")
    print("-" * 40)
    
    return merged_df


if __name__ == "__main__":
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    MERGED_DIR.mkdir(parents=True, exist_ok=True)
    
    merge_raw_sources(RAW_DIR, MERGED_DIR)