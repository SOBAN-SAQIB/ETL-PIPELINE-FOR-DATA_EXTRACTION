import os
import re
import logging
import pandas as pd
import numpy as np
from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)

# ----------------------------------------------------
# CONFIG
# ----------------------------------------------------

SKILLS = [
    "python",
    "sql",
    "spark",
    "pyspark",
    "airflow",
    "docker",
    "kubernetes",
    "aws",
    "azure",
    "gcp",
    "tensorflow",
    "pytorch",
    "machine learning",
    "deep learning",
    "nlp",
    "llm",
    "tableau",
    "power bi",
    "excel",
    "windows",
    "office 365",
    "active directory",
    "linux",
    "java",
    "c++",
    "javascript",
    "react",
    "nodejs",
    "mongodb",
    "mysql",
    "postgresql"
]

# ----------------------------------------------------
# HELPER FUNCTIONS
# ----------------------------------------------------

def clean_html(text):
    """
    Remove HTML tags.
    """
    if pd.isna(text):
        return ""

    return BeautifulSoup(
        str(text),
        "html.parser"
    ).get_text(
        separator=" ",
        strip=True
    )


def fix_encoding(text):
    """
    Fix mojibake issues such as:
    fÃ¼r -> für
    """
    if pd.isna(text):
        return ""

    try:
        return str(text).encode("latin1").decode("utf-8")
    except:
        return str(text)


def extract_skills(text):

    text = str(text).lower()

    found = []

    for skill in SKILLS:
        if skill in text:
            found.append(skill)

    return ", ".join(sorted(set(found)))


def count_skills(skill_string):

    if pd.isna(skill_string):
        return 0

    if skill_string == "":
        return 0

    return len(skill_string.split(","))


def extract_experience(text):

    text = str(text).lower()

    patterns = [
        r'(\d+)\+?\s*(?:year|years)',
        r'(\d+)\+?\s*(?:yr|yrs)',
        r'(\d+)\+?\s*(?:jahre)',
    ]

    for pattern in patterns:

        matches = re.findall(pattern, text)

        if matches:
            return int(matches[0])

    return np.nan


def categorize_job(title):

    title = str(title).lower()

    if any(x in title for x in [
        "data engineer",
        "etl",
        "pipeline engineer"
    ]):
        return "Data Engineering"

    elif any(x in title for x in [
        "machine learning engineer",
        "ml engineer"
    ]):
        return "ML Engineering"

    elif any(x in title for x in [
        "ai engineer",
        "llm engineer",
        "genai"
    ]):
        return "AI Engineering"

    elif any(x in title for x in [
        "data scientist"
    ]):
        return "Data Science"

    elif any(x in title for x in [
        "analyst",
        "analytics"
    ]):
        return "Data Analytics"

    elif any(x in title for x in [
        "software engineer",
        "software developer",
        "backend",
        "frontend",
        "full stack"
    ]):
        return "Software Engineering"

    elif any(x in title for x in [
        "devops",
        "cloud engineer",
        "site reliability"
    ]):
        return "Cloud / DevOps"

    elif any(x in title for x in [
        "security engineer",
        "cyber security"
    ]):
        return "Cyber Security"

    return "Other"


def clean_job_type(job_type):

    job_type = str(job_type).lower()

    if "full" in job_type:
        return "Full-Time"

    elif "part" in job_type:
        return "Part-Time"

    elif "contract" in job_type:
        return "Contract"

    elif "intern" in job_type:
        return "Internship"

    return "Other"


# ----------------------------------------------------
# MAIN TRANSFORMATION
# ----------------------------------------------------

def execute_transform(input_file_path, output_dir_path):

    logger.info(
        f"Reading input file: {input_file_path}"
    )

    os.makedirs(
        output_dir_path,
        exist_ok=True
    )

    df = pd.read_csv(input_file_path)

    initial_rows = len(df)

    logger.info(
        f"Initial records: {initial_rows}"
    )

    # ------------------------------------------------
    # Remove duplicates
    # ------------------------------------------------

    if "job_id" in df.columns:
        df.drop_duplicates(
            subset=["job_id"],
            inplace=True
        )

    # ------------------------------------------------
    # Clean text columns
    # ------------------------------------------------

    text_columns = [
        "title",
        "company_name",
        "description",
        "location_raw",
        "category_raw",
        "tags_raw"
    ]

    for col in text_columns:

        if col in df.columns:

            df[col] = (
                df[col]
                .fillna("")
                .astype(str)
                .str.strip()
            )

            df[col] = df[col].apply(
                fix_encoding
            )

    # ------------------------------------------------
    # Clean Description HTML
    # ------------------------------------------------

    if "description" in df.columns:

        df["description"] = (
            df["description"]
            .apply(clean_html)
        )

    # ------------------------------------------------
    # Missing Values
    # ------------------------------------------------

    object_cols = df.select_dtypes(
        include=["object"]
    ).columns

    numeric_cols = df.select_dtypes(
        include=[np.number]
    ).columns

    df[object_cols] = df[
        object_cols
    ].fillna(
        "Not Specified"
    )

    df[numeric_cols] = df[
        numeric_cols
    ].fillna(0)

    # ------------------------------------------------
    # Publication Date
    # ------------------------------------------------

    if "publication_date" in df.columns:

        df["publication_date"] = pd.to_datetime(
            df["publication_date"],
            unit="s",
            errors="coerce"
        )

    # ------------------------------------------------
    # Remote Status
    # ------------------------------------------------

    if "remote_status" in df.columns:

        df["remote_status"] = (
            df["remote_status"]
            .astype(str)
            .str.upper()
            .map({
                "TRUE": 1,
                "FALSE": 0
            })
            .fillna(0)
            .astype(int)
        )

    # ------------------------------------------------
    # Job Type
    # ------------------------------------------------

    if "job_type" in df.columns:

        df["job_type_clean"] = (
            df["job_type"]
            .apply(clean_job_type)
        )

    # ------------------------------------------------
    # Skill Extraction
    # ------------------------------------------------

    if "description" in df.columns:

        df["extracted_skills"] = (
            df["description"]
            .apply(extract_skills)
        )

    # ------------------------------------------------
    # Experience Extraction
    # ------------------------------------------------

    if "description" in df.columns:

        df["experience_years_min"] = (
            df["description"]
            .apply(extract_experience)
        )

    # ------------------------------------------------
    # Job Category
    # ------------------------------------------------

    if "title" in df.columns:

        df["job_category_clean"] = (
            df["title"]
            .apply(categorize_job)
        )

    # ------------------------------------------------
    # ML Feature Engineering
    # ------------------------------------------------

    df["title_length"] = (
        df["title"]
        .astype(str)
        .str.len()
    )

    df["description_length"] = (
        df["description"]
        .astype(str)
        .str.len()
    )

    df["company_name_length"] = (
        df["company_name"]
        .astype(str)
        .str.len()
    )

    df["num_skills"] = (
        df["extracted_skills"]
        .apply(count_skills)
    )

    df["salary_available"] = np.where(
        (
            df.get("salary_min_usd", 0) > 0
        ) |
        (
            df.get("salary_max_usd", 0) > 0
        ),
        1,
        0
    )

    # ------------------------------------------------
    # Filter Invalid Records
    # ------------------------------------------------

    if "title" in df.columns:

        df = df[
            df["title"]
            .astype(str)
            .str.strip()
            .ne("")
        ]

    if "job_url" in df.columns:

        df = df[
            df["job_url"]
            .astype(str)
            .str.startswith(
                "http",
                na=False
            )
        ]

    # ------------------------------------------------
    # Final Deduplication
    # ------------------------------------------------

    if "job_url" in df.columns:

        df.drop_duplicates(
            subset=["job_url"],
            inplace=True
        )

    # ------------------------------------------------
    # Save
    # ------------------------------------------------

    output_file = os.path.join(
        output_dir_path,
        "clean_ai_ml_data_jobs.csv"
    )

    df.to_csv(
        output_file,
        index=False
    )

    final_rows = len(df)

    logger.info(
        f"Finished processing."
    )

    logger.info(
        f"Rows Before: {initial_rows}"
    )

    logger.info(
        f"Rows After: {final_rows}"
    )

    logger.info(
        f"Saved: {output_file}"
    )

    return {
        "initial_row_count": initial_rows,
        "final_row_count": final_rows,
        "saved_to": output_file
    }


if __name__ == "__main__":
    DEFAULT_INPUT_FILE = os.path.join(
        "data",
        "merged",
        "merged_raw_jobs.csv"
    )

    DEFAULT_OUTPUT_DIR = os.path.join(
        "data",
        "processed"
    )

    os.makedirs(DEFAULT_OUTPUT_DIR, exist_ok=True)

    execute_transform(
        DEFAULT_INPUT_FILE,
        DEFAULT_OUTPUT_DIR
    )