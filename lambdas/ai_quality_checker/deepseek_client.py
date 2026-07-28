import json
import os
import time

import requests

DEEPSEEK_URL = "https://api.deepseek.com/chat/completions"
MAX_RETRIES = 3
RETRY_BACKOFF_SECONDS = 2

REQUIRED_REPORT_KEYS = {
    "quality_score",
    "issues_found",
    "recommendations",
    "overall_assessment",
}


def _parse_response_content(content: str) -> dict:
    cleaned = content.strip()

    if cleaned.startswith("```"):
        lines = cleaned.splitlines()

        if lines and lines[0].strip().startswith("```"):
            lines = lines[1:]

        if lines and lines[-1].strip() == "```":
            lines = lines[:-1]

        cleaned = "\n".join(lines).strip()

    report = json.loads(cleaned)

    missing_keys = REQUIRED_REPORT_KEYS - report.keys()

    if missing_keys:
        raise ValueError(
            "DeepSeek response is missing keys: "
            + ", ".join(sorted(missing_keys))
        )

    quality_score = float(report["quality_score"])

    if not 0 <= quality_score <= 100:
        raise ValueError(
            "DeepSeek quality_score must be between 0 and 100"
        )

    if not isinstance(report["issues_found"], list):
        raise ValueError("issues_found must be a list")

    if not isinstance(report["recommendations"], list):
        raise ValueError("recommendations must be a list")

    if not isinstance(report["overall_assessment"], str):
        raise ValueError("overall_assessment must be a string")

    report["quality_score"] = quality_score

    return report


def get_quality_report(stats: dict, sample_csv: str) -> dict:
    api_key = os.getenv("DEEPSEEK_API_KEY")

    if not api_key:
        raise ValueError(
            "DEEPSEEK_API_KEY is missing from the environment"
        )

    prompt = f"""You are a data quality analyst.
Analyse this NYC taxi dataset statistics and sample rows.

STATISTICS:
{json.dumps(stats, indent=2)}

SAMPLE (first 10 rows as CSV):
{sample_csv}

Respond ONLY with valid JSON in this exact format:
{{
  "quality_score": <number from 0 to 100>,
  "issues_found": [<string>, ...],
  "recommendations": [<string>, ...],
  "overall_assessment": "<string>"
}}"""

    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }

    body = {
        "model": os.getenv(
            "DEEPSEEK_MODEL",
            "deepseek-chat",
        ),
        "max_tokens": int(
            os.getenv("DEEPSEEK_MAX_TOKENS", "800")
        ),
        "temperature": 0.1,
        "messages": [
            {
                "role": "user",
                "content": prompt,
            }
        ],
    }

    last_error = None

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = requests.post(
                DEEPSEEK_URL,
                headers=headers,
                json=body,
                timeout=30,
            )

            response.raise_for_status()

            response_data = response.json()
            content = response_data["choices"][0]["message"]["content"]

            return _parse_response_content(content)

        except (
            requests.RequestException,
            json.JSONDecodeError,
            KeyError,
            TypeError,
            ValueError,
        ) as error:
            last_error = error

            print(
                f"DeepSeek attempt {attempt}/{MAX_RETRIES} "
                f"failed: {error}"
            )

            if attempt < MAX_RETRIES:
                time.sleep(
                    RETRY_BACKOFF_SECONDS * attempt
                )

    raise RuntimeError(
        f"DeepSeek API failed after {MAX_RETRIES} attempts: "
        f"{last_error}"
    )