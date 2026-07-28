# DataFlow AI

> Serverless ETL pipeline that cleans 50,000 NYC taxi records daily, audits them with an AI quality checker, and loads them into RDS MySQL — fully automated, fully observable, zero servers.

---

## What It Does

Raw data is dirty. Nulls, impossible timestamps, negative fares, duplicates — every data team deals with this. DataFlow AI handles it automatically:

1. **Extracts** 50,000 NYC taxi records from a public dataset every morning
2. **Cleans** them using 7 deterministic rules, dropping ~5.9% of invalid rows
3. **Audits** the cleaned data using DeepSeek LLM, which returns a quality score and plain-English recommendations
4. **Loads** validated records into RDS MySQL with a full audit trail
5. **Alerts** on failures, low quality scores, and high rejection rates via CloudWatch + SNS

The entire pipeline runs on AWS Lambda — no EC2, no idle servers, no fixed compute cost.

---

## Architecture

```
EventBridge (7AM UTC daily)
        │
        ▼
┌─────────────────────┐
│  Lambda 1           │  Downloads Parquet → samples 50k rows → uploads CSV
│  etl-extractor      │
└────────┬────────────┘
         │ S3 PUT raw/
         ▼
┌─────────────────────┐
│  Lambda 2           │  Applies 7 cleaning rules → publishes 3 CloudWatch metrics
│  etl-transformer    │
└────────┬────────────┘
         │ S3 PUT processed/
         ├─────────────────────────────────────┐
         ▼                                     ▼
┌─────────────────────┐             ┌─────────────────────┐
│  Lambda 3           │             │  Lambda 4           │
│  ai-quality-checker │             │  etl-loader         │
│                     │             │                     │
│  Calls DeepSeek API │             │  Bulk-inserts into  │
│  QualityScore = 85  │             │  RDS MySQL via VPC  │
│  Saves JSON report  │             │  Logs pipeline run  │
└─────────────────────┘             └─────────────────────┘
         │                                     │
         └──────────── All failures ───────────┘
                              │
                              ▼
                    SQS Dead-Letter Queue
```

Lambda 3 and Lambda 4 run in parallel when a processed CSV lands in S3 — Lambda 3 via S3 notification, Lambda 4 via EventBridge rule.

---

## Tech Stack

| Layer | Technology |
|---|---|
| Compute | AWS Lambda (Python 3.11) |
| Storage | S3 (raw / processed / reports) |
| Database | RDS MySQL 8.0 — db.t3.micro |
| Scheduling | EventBridge cron(0 7 * * ? *) |
| Event routing | EventBridge S3 notifications |
| Failure handling | SQS Standard Queue (DLQ) |
| Observability | CloudWatch metrics, alarms, logs |
| Alerting | SNS email |
| AI layer | DeepSeek API (deepseek-chat) |
| Data | NYC Yellow Taxi Jan 2023 — 3M rows, sampled to 50k |

---

## The AI Quality Checker

This is the layer that makes DataFlow AI different from a standard ETL pipeline.

After every cleaning run, Lambda 3 computes five statistical metrics on the cleaned data — null rate, duplicate rate, outlier rates on fare and distance, and schema completeness — then sends them to the DeepSeek API with a 10-row sample:

```
→ DeepSeek receives: statistics + sample rows
← DeepSeek returns:
    {
      "quality_score": 85,
      "issues_found": ["Low outlier rate on fare_amount"],
      "recommendations": ["Monitor fare_amount beyond 3 std dev"],
      "overall_assessment": "Dataset is clean and suitable for analysis"
    }
```

The `quality_score` is published to CloudWatch. If it drops below 70, an alarm fires and an SNS email is sent before any bad data reaches the database.

---

## Data Cleaning Rules

Seven rules applied in sequence by the transformer:

| # | Column | Condition | Action |
|---|---|---|---|
| 1 | trip_distance | ≤ 0 or > 200 | Drop |
| 2 | fare_amount | ≤ 0 or > 1000 | Drop |
| 3 | passenger_count | < 1 or > 8 | Drop |
| 4 | pickup_datetime | null | Drop |
| 5 | dropoff vs pickup | dropoff ≤ pickup | Drop |
| 6 | total_amount | < fare_amount | Drop |
| 7 | all columns | exact duplicate | Keep first |

A typical run: **50,000 in → 47,067 out → 2,933 dropped (5.9%)**

---

## Observability

**6 custom CloudWatch metrics** under the `DataFlowAI` namespace:

`RowsExtracted` · `RowsCleaned` · `RowsRejected` · `QualityScore` · `RowsLoaded` · `PipelineDurationMs`

**3 automated alarms:**

| Alarm | Triggers when |
|---|---|
| QualityScoreLow | QualityScore < 70 |
| PipelineFailure | Any Lambda error count > 0 |
| RowRejectionHigh | Rejection rate > 30% |

All alarms send email via SNS. All Lambda logs stream to CloudWatch log groups.

---

## Local Setup

```bash
git clone https://github.com/YOUR_USERNAME/dataflow-ai.git
cd dataflow-ai
python -m venv .venv && source .venv/bin/activate
pip install -r lambdas/etl_extractor/requirements.txt
cp .env.example .env   # fill in your values
```

Required environment variables:

```env
AWS_ACCESS_KEY_ID=...
AWS_SECRET_ACCESS_KEY=...
AWS_REGION=us-east-1
S3_BUCKET_NAME=dataflow-ai-bucket
RDS_HOST=...rds.amazonaws.com
RDS_DATABASE=dataflow_db
RDS_USERNAME=admin
RDS_PASSWORD=...
DEEPSEEK_API_KEY=...
CLOUDWATCH_NAMESPACE=DataFlowAI
MAX_ROWS_PER_RUN=50000
```

Run each stage locally before deploying:

```bash
python local_dev/test_extractor.py
python local_dev/test_transformer.py
python local_dev/test_quality.py
python local_dev/test_loader.py
```

---

## Run a Full Pipeline Test

Invoke the extractor once — the rest of the chain runs automatically:

```bash
aws lambda invoke \
  --function-name dataflow-ai-extractor \
  --payload '{}' \
  --cli-binary-format raw-in-base64-out \
  --region us-east-1 \
  response.json
```

Verify the results:

```bash
# Rows loaded into RDS
mysql -h YOUR_RDS_ENDPOINT -u admin -p dataflow_db \
  -e "SELECT COUNT(*) FROM nyc_taxi_clean;"
# → 47,067

# Pipeline audit log
mysql -h YOUR_RDS_ENDPOINT -u admin -p dataflow_db \
  -e "SELECT run_date, rows_after_cleaning, pipeline_status FROM pipeline_runs ORDER BY id DESC LIMIT 3;"

# DLQ must be empty
aws sqs get-queue-attributes \
  --queue-url YOUR_SQS_URL \
  --attribute-names ApproximateNumberOfMessages
# → "ApproximateNumberOfMessages": "0"
```

---

## Key Design Decisions

**Why Lambda over EC2?** Zero idle cost. Each function runs for 1–10 seconds and stops. The entire project costs $0 within AWS Free Tier.

**Why EventBridge for the loader trigger?** The quality checker and loader both need to react to the same S3 object. S3 can notify one Lambda per prefix/suffix filter without conflicts. EventBridge handles the second notification path cleanly.

**Why least-privilege IAM?** Each Lambda has its own role scoped to exactly the S3 prefixes it touches. If any function is misconfigured or compromised, it cannot affect the others.

**Why a DLQ?** Lambda's async invocation retries silently on failure. Without a DLQ, a failed transformer invocation disappears with no trace. With the DLQ, every failure is captured, inspectable, and replayable.

**Why VPC endpoints for the loader?** The loader runs inside the RDS VPC. VPC endpoints for S3 and CloudWatch keep all traffic on the AWS private network — no NAT gateway required, no public internet exposure.

---

## Cost

Designed to run at **$0.00** within AWS Free Tier.

DeepSeek API: ~$0.001 per run. Ten days of development and testing cost less than $0.05.

---

## Project Structure

```
dataflow-ai/
├── lambdas/
│   ├── etl_extractor/       # Lambda 1 — download + sample + upload
│   ├── etl_transformer/     # Lambda 2 — 7 cleaning rules
│   ├── ai_quality_checker/  # Lambda 3 — DeepSeek quality report
│   └── etl_loader/          # Lambda 4 — RDS bulk insert
├── infrastructure/
│   └── iam_policies/        # Least-privilege policy JSON per Lambda
├── local_dev/               # Local test scripts for each Lambda
├── sql/
│   └── schema.sql           # CREATE TABLE for nyc_taxi_clean + pipeline_runs
├── .env.example
└── README.md
```

---

## Security Notes

- Never commit `.env` — it is excluded in `.gitignore`
- Lambda functions authenticate via IAM execution roles, not access keys
- RDS is inside a VPC; the security group allows port 3306 only from the Lambda security group
- For production: use AWS Secrets Manager instead of environment variables for RDS credentials and the DeepSeek API key