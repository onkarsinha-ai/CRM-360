# Customer 360 & CAR Platform Design

**Date:** 2026-06-22  
**Author:** Senior Data Engineer Candidate  
**Status:** Design Approved  
**Context:** Mal — AI-native Islamic digital bank  
**Scope:** Foundational Customer 360 and Customer Analytics Record (CAR) platform for Q2 launch

---

## 1. Executive Summary

This document designs a unified Customer 360 and Customer Analytics Record (CAR) platform for Mal. The platform consolidates fragmented customer data from Salesforce (CRM), the core banking platform, and Amplitude (mobile analytics) into a single AWS-native data lakehouse. It supports both operational personalization use cases and AI/ML consumption, with GDPR-aligned consent and tiered PII access controls.

**Key decisions**
- **Lakehouse-first architecture** on AWS (S3 + Glue + Redshift Serverless) for flexibility, scale, and ML readiness.
- **Deterministic identity resolution for v1 launch** (national ID, email, phone, account number); probabilistic matching for unresolved clusters deferred to Days 61–90.
- **Explicit PII tiering** (T0–T3) with Lake Formation, dynamic masking, and tokenization.
- **Daily CAR v1 snapshot** delivered as Parquet to S3 and exposed in Redshift for ad-hoc exploration.

---

## 2. Assumptions

- Source systems currently do not feed AWS; ingestion pipelines must be built.
- No universal customer ID exists across systems; identity resolution is required.
- Matching keys available include: national ID, email, mobile phone, account number, device/advertising ID, and name + DOB.
- Consent capture is inconsistent across systems; a centralized consent registry must be established.
- Q2 launch targets 500K customers in Year 1.
- Islamic banking context implies no interest-based attributes; product and risk attributes will be Shariah-compliant.

---

## 3. Architecture Overview

### 3.1 AWS Stack

| Layer | Service | Purpose |
|---|---|---|
| Ingestion | AWS DMS | CDC/replicate Salesforce and core banking |
| Ingestion | Kinesis Data Firehose | Stream Amplitude events |
| Storage | S3 | Raw, curated, and export zones |
| Processing | AWS Glue (PySpark) | Cleansing, identity resolution, CAR generation |
| Analytics | Redshift Serverless | Customer 360 marts and ad-hoc SQL |
| Governance | Lake Formation + KMS | Column/row-level access, encryption |
| Metadata | RDS/Aurora PostgreSQL (single Aurora Serverless v2 cluster in the data VPC) | Consent registry, audit log, config |
| Orchestration | Step Functions + EventBridge | Pipeline scheduling and failure handling |
| Monitoring | CloudWatch + SNS | SLA alerts and data quality notifications |

### 3.2 Data Flow

```
Salesforce ──┐
Core banking ├─→ DMS/Firehose ──→ S3 raw zone ──→ Glue ETL ──→ S3 curated + Redshift
Amplitude ───┘                                      │
                                                    ↓
                                              Customer 360 marts
                                                    ↓
                                               CAR v1 exports
                                                    ↓
                                              AI team consumption
```

### 3.3 S3 Zone Layout

```
s3://mal-data-lake/
  raw/
    salesforce/contact/YYYY/MM/DD/
    salesforce/case/YYYY/MM/DD/
    banking/customer/YYYY/MM/DD/
    banking/account/YYYY/MM/DD/
    banking/transaction/YYYY/MM/DD/
    amplitude/event/YYYY/MM/DD/
  curated/
    entity/party/
    entity/party_account/
    entity/party_contact/
    entity/party_consent/
    car/v1/snapshot_date=YYYY-MM-DD/
  exports/
    ai/car/v1/YYYY-MM-DD/
  quarantine/
    identity_low_confidence/
    pii_leakage/
```

---

## 4. Identity Resolution Strategy

### 4.1 Matching Keys

| Priority | Key | Source(s) | Confidence |
|---|---|---|---|
| 1 | National ID / passport | Core banking KYC, Salesforce | High |
| 2 | Email | Salesforce, core banking, Amplitude | Medium-High |
| 3 | Mobile phone | Core banking, Salesforce | Medium-High |
| 4 | Account number | Core banking → Salesforce (if linked) | High |
| 5 | Device ID / Advertising ID | Amplitude | Medium |
| 6 | Name + DOB (fuzzy) | Core banking, Salesforce | Low |

### 4.2 Matching Strategy

**Pass 1: Deterministic (v1 launch scope)**
- Exact match on national ID, account number, email, and mobile phone.
- Each connected component receives a `mal_party_id`.
- Sets `match_confidence = high`.

**Pass 2: Probabilistic (post-launch, Days 61–90)**
- For records not resolved by Pass 1, run weighted fuzzy matching on name + DOB + phone/email.
- Candidate tooling: Spark GraphX or `splink`.
- Weights will be tuned against a labeled evaluation set; initial weights: name+DOB 0.4, email 0.3, phone 0.3.
- Threshold: match score ≥0.85 for medium confidence; <0.85 quarantined for manual review.
- This pass is intentionally excluded from the v1 data flow to de-risk the Q2 launch.
- The v1 pipeline writes only `high` confidence records (from Pass 1). The `match_confidence` column and identity resolution job are designed so Pass 2 can be added later without schema changes.

### 4.3 Survivorship Rules

| Attribute | Source of truth | Tie-breaker |
|---|---|---|
| Legal name | Core banking KYC | Most recent KYC date |
| Email | Salesforce | Most recently verified |
| Mobile phone | Core banking | Most recent update |
| Address | Core banking KYC | Most recent KYC |
| Marketing consent | Salesforce | Latest timestamp |
| Account data | Core banking | — |

### 4.4 Golden Record

- Each resolved cluster is assigned a `mal_party_id` (UUIDv7, time-sortable).
- Source IDs are retained in `party_source_xref` for lineage.
- Match confidence and match timestamp are persisted.
- Source system IDs are never discarded.

### 4.5 Sample Pseudocode for Identity Resolution

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, regexp_replace, when

# Load normalized source entities
crm = spark.table("raw.salesforce_contact")
bank_customer = spark.table("raw.banking_customer")
bank_account = spark.table("raw.banking_account")
amplitude = spark.table("raw.amplitude_user")

# Normalize keys
norm = lambda c: lower(regexp_replace(col(c), r"\s+", ""))

crm = crm.withColumn("email_key", norm("email")) \
       .withColumn("phone_key", norm("phone"))

bank_customer = bank_customer.withColumn("email_key", norm("email")) \
                             .withColumn("phone_key", norm("phone"))

# Deterministic edges for v1 launch
edges = (
    crm.join(bank_customer, on="national_id", how="inner")
       .selectExpr("crm.source_id as src_a", "bank_customer.source_id as src_b", "'national_id' as match_key", "1.0 as score")
    .unionByName(
    crm.join(bank_customer, on="email_key", how="inner")
       .selectExpr("crm.source_id as src_a", "bank_customer.source_id as src_b", "'email' as match_key", "0.9 as score")
    )
    .unionByName(
    crm.join(bank_customer, on="phone_key", how="inner")
       .selectExpr("crm.source_id as src_a", "bank_customer.source_id as src_b", "'phone' as match_key", "0.9 as score")
    )
)

# Connected components assigns cluster_id
clusters = connected_components(edges)

# Assign mal_party_id to each cluster
party = clusters.withColumn("mal_party_id", generate_uuid())

# Apply survivorship rules to build golden record
golden = (
    party.join(all_sources, "source_id")
         .groupBy("mal_party_id")
         .agg(
             first_by_recency("legal_name", "kyc_updated_at").alias("legal_name"),
             first_by_recency("email", "email_verified_at").alias("email"),
             first_by_recency("phone", "phone_updated_at").alias("phone"),
             max("match_confidence").alias("match_confidence"),
             current_timestamp().alias("golden_record_created_at")
         )
)

golden.write.mode("overwrite").saveAsTable("curated.party")
```

---

## 5. Customer 360 Schema

### 5.1 Entity-Relationship Diagram

```mermaid
erDiagram
    PARTY ||--o{ PARTY_SOURCE_XREF : has
    PARTY ||--o{ PARTY_ACCOUNT : owns
    PARTY ||--o{ PARTY_CONTACT : has
    PARTY ||--o{ PARTY_CONSENT : grants
    PARTY ||--o{ PARTY_RELATIONSHIP : relates_to
    PARTY ||--o{ PARTY_SEGMENT : belongs_to
    PARTY_ACCOUNT ||--|| BANKING_ACCOUNT : maps_to
    PARTY_CONTACT ||--o{ CONTACT_HISTORY : history
```

### 5.2 Core Tables

**`customer_360.party`**
| Column | Type | Notes |
|---|---|---|
| mal_party_id | VARCHAR(36) | Golden record UUID |
| legal_name | VARCHAR(255) | From KYC |
| date_of_birth | DATE | |
| primary_email | VARCHAR(255) | |
| primary_phone | VARCHAR(50) | |
| primary_address | VARCHAR(500) | |
| kyc_status | VARCHAR(50) | verified / pending / rejected |
| kyc_updated_at | TIMESTAMP | |
| match_confidence | VARCHAR(20) | high / medium / low |
| pep_flag | BOOLEAN | Politically exposed person flag from KYC |
| account_tenure_days | INT | Nightly computed from earliest active `party_account.open_date`; stored in the golden record snapshot. `party` is treated as a nightly snapshot of resolved attributes, not an SCD Type 2 table. |
| created_at | TIMESTAMP | |
| updated_at | TIMESTAMP | |

**`customer_360.party_source_xref`**
| Column | Type | Notes |
|---|---|---|
| mal_party_id | VARCHAR(36) | FK |
| source_system | VARCHAR(50) | salesforce / banking / amplitude |
| source_entity | VARCHAR(50) | contact / customer / user |
| source_id | VARCHAR(255) | Original ID |
| source_record_hash | VARCHAR(64) | For change detection |
| linked_at | TIMESTAMP | |

**`customer_360.party_account`**
| Column | Type | Notes |
|---|---|---|
| account_id | VARCHAR(255) | PK |
| mal_party_id | VARCHAR(36) | FK |
| account_type | VARCHAR(50) | savings / current / investment |
| shariah_product_code | VARCHAR(50) | e.g., mudarabah, wadiah, takaful; null if not classified |
| open_date | DATE | |
| status | VARCHAR(50) | active / dormant / closed |
| currency | VARCHAR(3) | |

**`customer_360.party_contact`**
| Column | Type | Notes |
|---|---|---|
| contact_id | VARCHAR(255) | PK |
| mal_party_id | VARCHAR(36) | FK |
| contact_type | VARCHAR(20) | email / phone / address |
| value | VARCHAR(500) | |
| verified | BOOLEAN | |
| valid_from | TIMESTAMP | |
| valid_to | TIMESTAMP | SCD Type 2 |

**`customer_360.party_consent`**
| Column | Type | Notes |
|---|---|---|
| consent_id | VARCHAR(255) | PK |
| mal_party_id | VARCHAR(36) | FK |
| purpose | VARCHAR(50) | marketing / analytics / ai_model / kyc |
| channel | VARCHAR(50) | email / sms / app / all |
| status | VARCHAR(20) | granted / withdrawn / pending |
| recorded_at | TIMESTAMP | |
| source_system | VARCHAR(50) | |

**`customer_360.party_relationship`**
| Column | Type | Notes |
|---|---|---|
| relationship_id | VARCHAR(255) | PK |
| from_party_id | VARCHAR(36) | FK |
| to_party_id | VARCHAR(36) | FK |
| relationship_type | VARCHAR(50) | household / business / authorized_user |
| valid_from | DATE | |
| valid_to | DATE | |

### 5.3 Consent Summary Table

**`analytics.consent_summary`** (materialized daily from `party_consent`)
| Column | Type | Notes |
|---|---|---|
| mal_party_id | VARCHAR(36) | FK |
| consent_analytics | BOOLEAN | Latest status for analytics purpose |
| consent_ai_model | BOOLEAN | Latest status for AI model purpose |
| consent_marketing | BOOLEAN | Latest status for marketing purpose |
| latest_consent_at | TIMESTAMP | Most recent consent change |

### 5.4 Key Data Marts

- **`mart_customer_profile`:** one row per `mal_party_id`, latest golden attributes, consent flags, and match confidence.
- **`mart_customer_engagement`:** aggregated Salesforce + Amplitude interactions.
- **`mart_customer_financial`:** balances, transaction counts, product holdings.

---

## 6. PII Access Tier Model

### 6.1 Tier Definitions

| Tier | Role examples | Data access | Masking |
|---|---|---|---|
| T0 — Platform | Data platform engineers | Raw S3 buckets, KMS decrypt keys, Glue scripts | Not a database tier; access controlled via IAM + KMS + Lake Formation |
| T1 — Privileged | Fraud ops, KYC analysts | Full PII in `customer_360.party*` | Unmasked; full audit log |
| T2 — Marketing/Analytics | Growth analysts, product | Hashed IDs + masked contact info | Email/phone masked; name tokenized |
| T3 — AI/ML | Data scientists | Pseudonymized feature sets only | No direct PII; `party_token` only |

### 6.2 Technical Controls

- **T0 (Platform tier):** Granted to data platform engineers via IAM roles. Includes read access to raw S3 zones (which may contain PII at rest, encrypted and audit-logged), Glue job development, KMS operations, and read-only access to curated non-PII tables (e.g., `car_daily`) for operational debugging. Access to `customer_360.party` and other Redshift PII tables requires temporary T1 role assumption through a documented break-glass process: approval via ServiceNow ticket, 4-hour time-bound role, full audit trail.
- **Lake Formation:** column-level grants on S3 and Redshift Spectrum for T1/T2/T3.
- **Redshift dynamic data masking:** masks email/phone for T2 users automatically.
- **Pseudonymization:** `party_token = SHA-256(mal_party_id || daily_salt)`; reversible only by T0 via salt lookup in Secrets Manager.
- **Row filters:** consent flags restrict rows by purpose.
- **Audit:** all T1 access logged to `audit.pii_access_log`.

### 6.3 Sample Masking Views

```sql
-- T2 view: analysts see masked PII
CREATE VIEW customer_360.v_party_t2 AS
SELECT
  mal_party_id,
  REGEXP_REPLACE(legal_name, '.', '*', 3, 20) AS legal_name,
  REGEXP_REPLACE(primary_email, '.+@', '***@') AS primary_email,
  REGEXP_REPLACE(primary_phone, '\d{4}$', '****') AS primary_phone,
  kyc_status,
  match_confidence
FROM customer_360.party;

-- T3 view: AI team sees tokens only
CREATE VIEW analytics.v_car_t3 AS
SELECT
  party_token,
  snapshot_date,
  avg_balance_30d,
  txn_count_30d,
  app_sessions_30d,
  consent_ai_model
FROM analytics.car_daily
WHERE consent_ai_model = TRUE;
```

---

## 7. CAR v1 Schema

### 7.1 Definition

The Customer Analytics Record (CAR) is a daily, pseudonymized feature record: one row per `mal_party_id` per day. It is the primary data product for the AI team’s credit scoring and fraud models.

### 7.2 Schema

**`analytics.car_daily`** (partitioned by `snapshot_date`)

| Column | Type | Description |
|---|---|---|
| party_token | VARCHAR(64) | Pseudonymized party ID |
| snapshot_date | DATE | Feature snapshot date |
| match_confidence | VARCHAR(20) | high / medium / low |
| avg_balance_30d | DECIMAL(18,2) | Average daily balance |
| txn_count_30d | INT | Transaction count |
| inflow_30d | DECIMAL(18,2) | Total credits |
| outflow_30d | DECIMAL(18,2) | Total debits |
| product_count | INT | Number of active products |
| app_sessions_30d | INT | Mobile app sessions |
| unique_features_used_30d | INT | Count of distinct features used |
| last_login_days | INT | Days since last *successful* app login |
| support_tickets_30d | INT | Support cases raised |
| kyc_status | VARCHAR(50) | KYC status |
| pep_flag | BOOLEAN | Politically exposed person |
| account_tenure_days | INT | Days since first account opening |
| failed_login_30d | INT | Failed login attempts |
| consent_analytics | BOOLEAN | |
| consent_ai_model | BOOLEAN | |
| consent_marketing | BOOLEAN | |
| data_quality_score | DECIMAL(3,2) | Placeholder 1.00 in v1; v2 will compute from per-column completeness weights. The ≥99.5% daily quality pass rate refers to row-level validation checks in Section 9.1, not this column. |

### 7.3 Population Logic

Count features (`support_tickets_30d`, `failed_login_30d`) are defaulted to `0` because absence of events is semantically zero. Financial and behavioral features remain nullable when source data is absent to preserve the distinction between "no activity" and "insufficient data."

```sql
WITH financial_features AS (
  SELECT
    a.mal_party_id,
    AVG(daily_balance) AS avg_balance_30d,
    COUNT(*) AS txn_count_30d,
    SUM(CASE WHEN txn_type = 'credit' THEN amount END) AS inflow_30d,
    SUM(CASE WHEN txn_type = 'debit' THEN amount END) AS outflow_30d,
    COUNT(DISTINCT a.account_id) AS product_count
  FROM customer_360.party_account a
  JOIN curated.transactions t ON a.account_id = t.account_id
  WHERE t.txn_date BETWEEN CURRENT_DATE - INTERVAL '30 days' AND CURRENT_DATE - INTERVAL '1 day'
  GROUP BY a.mal_party_id
),
behavioral_features AS (
  SELECT
    u.mal_party_id,
    COUNT(*) AS app_sessions_30d,
    COUNT(DISTINCT event_name) AS unique_features_used_30d
  FROM curated.amplitude_events u
  WHERE event_date BETWEEN CURRENT_DATE - INTERVAL '30 days' AND CURRENT_DATE - INTERVAL '1 day'
  GROUP BY u.mal_party_id
),
successful_login_features AS (
  SELECT
    u.mal_party_id,
    DATEDIFF(day, MAX(event_date), CURRENT_DATE) AS last_login_days
  FROM curated.amplitude_events u
  WHERE event_name = 'login_success'
    AND event_date BETWEEN CURRENT_DATE - INTERVAL '30 days' AND CURRENT_DATE - INTERVAL '1 day'
  GROUP BY u.mal_party_id
),
support_features AS (
  SELECT
    x.mal_party_id,
    COUNT(*) AS support_tickets_30d
  FROM customer_360.party_source_xref x
  JOIN raw.salesforce_case sc ON x.source_id = sc.contact_id AND x.source_system = 'salesforce'
  WHERE sc.created_date BETWEEN CURRENT_DATE - INTERVAL '30 days' AND CURRENT_DATE - INTERVAL '1 day'
  GROUP BY x.mal_party_id
),
login_features AS (
  SELECT
    u.mal_party_id,
    COUNT(*) AS failed_login_30d
  FROM curated.amplitude_events u
  WHERE event_name = 'login_failed'
    AND event_date BETWEEN CURRENT_DATE - INTERVAL '30 days' AND CURRENT_DATE - INTERVAL '1 day'
  GROUP BY u.mal_party_id
)
INSERT INTO analytics.car_daily
SELECT
  SHA2(p.mal_party_id || s.daily_salt, 256) AS party_token,
  CURRENT_DATE - INTERVAL '1 day' AS snapshot_date,
  p.match_confidence,
  f.avg_balance_30d,
  f.txn_count_30d,
  f.inflow_30d,
  f.outflow_30d,
  f.product_count,
  b.app_sessions_30d,
  b.unique_features_used_30d,
  sl.last_login_days,
  COALESCE(sf.support_tickets_30d, 0) AS support_tickets_30d,
  p.kyc_status,
  p.pep_flag,
  p.account_tenure_days,
  COALESCE(lf.failed_login_30d, 0) AS failed_login_30d,
  c.consent_analytics,
  c.consent_ai_model,
  c.consent_marketing,
  1.00 AS data_quality_score  -- placeholder for v1; computed in v2
FROM customer_360.party p
LEFT JOIN financial_features f ON p.mal_party_id = f.mal_party_id
LEFT JOIN behavioral_features b ON p.mal_party_id = b.mal_party_id
LEFT JOIN successful_login_features sl ON p.mal_party_id = sl.mal_party_id
LEFT JOIN support_features sf ON p.mal_party_id = sf.mal_party_id
LEFT JOIN login_features lf ON p.mal_party_id = lf.mal_party_id
LEFT JOIN analytics.consent_summary c ON p.mal_party_id = c.mal_party_id
CROSS JOIN config.daily_salt s
WHERE c.consent_analytics = TRUE AND c.consent_ai_model = TRUE;
```

**Consent default policy:** customers with no consent record are excluded from CAR (default-deny). This is intentional for GDPR alignment; only explicit `granted` statuses are included.

### 7.4 Refresh Cadence

- **Daily batch** starts at 02:00 UTC after all source loads complete.
- **Target completion:** 06:00 UTC.
- **Latency SLA:** <24 hours from end of source day.
- **Backfill:** idempotent by `snapshot_date`.

---

## 8. AI Team Data Interface

### 8.1 Consumption Pattern

- **Primary:** Daily Parquet snapshot at `s3://mal-data-lake/curated/car/v1/snapshot_date=YYYY-MM-DD/`.
- **Secondary:** Redshift read-only role `role_ai_readonly` for ad-hoc exploration of pseudonymized marts.
- **Future:** SageMaker Feature Store for online inference.

### 8.2 SLA Commitments

| Item | SLA |
|---|---|
| Daily CAR availability | 06:00 UTC |
| End-to-end latency | <24 hours |
| Schema stability | 30-day deprecation notice |
| Data quality | ≥99.5% rows pass validation |
| Failure notification | SNS alert within 15 minutes |

### 8.3 Data Contract

- Schema documented in `car_schema_v1.json`.
- `snapshot_date` partition guarantees reproducible training sets.
- `party_token` is stable per day; salt rotation on request.
- PII columns are explicitly absent; any addition requires privacy review.

---

## 9. Error Handling, Data Quality & Testing

### 9.1 Data Quality Checks

Row-level validation checks run before CAR export. A row "passes" only when all applicable checks pass. Target: ≥99.5% of CAR rows pass per day.

- Schema conformance for all incoming sources.
- Row count variance vs prior day: warning at ±20%, hard failure and pipeline halt at ±50%.
- Duplicate `mal_party_id` detection.
- Null rate thresholds per column, configured in `config.data_quality_rules`:
  - `mal_party_id`, `party_token`, `snapshot_date`: 0% null.
  - Financial features: ≤5% null.
  - Behavioral features: ≤15% null (expected for dormant users).
- **PII leakage detection on CAR output:**
  - Column whitelist check: CAR output may only contain columns listed in `car_schema_v1.json`.
  - Regex scan for email, phone, and national ID patterns in string columns.
  - Automated comparison against a blocklist of PII column names.
  - Any detection halts the pipeline and routes output to `s3://mal-data-lake/quarantine/pii_leakage/`.
- Identity resolution: flag clusters with >5 source records or conflicting high-confidence keys.

### 9.2 Error Handling

| Scenario | Handling |
|---|---|
| Source delay | Step Functions wait + SNS alert; skip CAR if incomplete |
| Low-confidence identity clusters | Quarantine to `s3://mal-data-lake/quarantine/identity_low_confidence/` |
| PII leakage in CAR | Halt pipeline, alert, and quarantine output |
| SLA breach | CloudWatch alarm → PagerDuty |
| Consent withdrawal | Retroactively exclude from next CAR build |

### 9.3 Testing Strategy

- Unit tests for matching and survivorship logic.
- Integration tests on anonymized sample data.
- Contract tests comparing CAR output to `car_schema_v1.json`.
- End-to-end orchestration tests in dev account.

---

## 10. 30/60/90 Day Execution Plan

### Days 1–30: Launch-Critical Foundation

- Provision AWS accounts, S3 zones, KMS, Redshift Serverless, RDS/Aurora.
- Build ingestion pipelines: DMS for Salesforce/core banking, Firehose for Amplitude.
- Implement deterministic identity resolution and golden record v1.
- Create `party`, `party_account`, `party_contact`, `party_consent` tables.
- Establish T0/T1/T2/T3 access controls, including AI team Redshift role and S3 export policy.
- Set up consent registry and audit logging.

### Days 31–60: CAR v1 + AI Interface

- Build transaction and behavioral aggregation Glue jobs.
- Implement CAR v1 schema and daily refresh.
- Deliver S3 Parquet exports + Redshift read-only role to AI team.
- Add data quality checks and PII leakage scans.
- Build marketing/engagement marts.
- Establish SLA monitoring and alerting.

### Days 61–90: Hardening + Scale

- Introduce probabilistic matching for unresolved clusters.
- Add support tickets, relationships, and segmentation marts.
- Build monitoring dashboards and runbooks.
- Load test to 500K customers; optimize partitioning and sort keys.
- Complete documentation and privacy audit.

### Key Dependencies

- Source system credentials and network access.
- KYC/Compliance sign-off on consent model.
- AI team confirmation of required feature set.
- Legal review of data retention and erasure policies.

---

## 11. Risks & Mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| Source systems have poor data quality | High | Start with deterministic matching; quarantine low-confidence clusters |
| Consent is incomplete at launch | High | Default to most restrictive; backfill consent capture |
| Tight Q2 deadline | High | Scope v1 to deterministic identity + core CAR features |
| PII leakage to AI team | Critical | Automated scans + row filters + tokenization |
| Scalability beyond 500K | Medium | Use S3 partitioning and Redshift sort keys; design for horizontal scale |

---

## 12. Success Criteria

- Customer 360 covers ≥95% of resolvable customers with high/medium confidence.
- CAR v1 available daily by 06:00 UTC with ≥99.5% data quality pass rate.
- PII access tiers enforced with zero leakage incidents.
- AI team can consume feature data via S3 and Redshift without direct PII access.
- Platform supports 500K customers in Year 1 with <24h data latency.

---

## 13. Appendix: CAR Schema Contract (`car_schema_v1.json`)

The following JSON contract defines the columns, types, and nullability for the AI team's daily CAR export. It is used for schema validation, contract tests, and PII leakage whitelist checks.

```json
{
  "schema_version": "1.0.0",
  "table": "analytics.car_daily",
  "partition_key": "snapshot_date",
  "format": "parquet",
  "columns": [
    {"name": "party_token", "type": "string", "nullable": false, "pii": false},
    {"name": "snapshot_date", "type": "date", "nullable": false, "pii": false},
    {"name": "match_confidence", "type": "string", "nullable": false, "pii": false},
    {"name": "avg_balance_30d", "type": "decimal(18,2)", "nullable": true, "pii": false},
    {"name": "txn_count_30d", "type": "int", "nullable": true, "pii": false},
    {"name": "inflow_30d", "type": "decimal(18,2)", "nullable": true, "pii": false},
    {"name": "outflow_30d", "type": "decimal(18,2)", "nullable": true, "pii": false},
    {"name": "product_count", "type": "int", "nullable": true, "pii": false},
    {"name": "app_sessions_30d", "type": "int", "nullable": true, "pii": false},
    {"name": "unique_features_used_30d", "type": "int", "nullable": true, "pii": false},
    {"name": "last_login_days", "type": "int", "nullable": true, "pii": false},
    {"name": "support_tickets_30d", "type": "int", "nullable": false, "pii": false},
    {"name": "kyc_status", "type": "string", "nullable": false, "pii": false},
    {"name": "pep_flag", "type": "boolean", "nullable": true, "pii": false},
    {"name": "account_tenure_days", "type": "int", "nullable": true, "pii": false},
    {"name": "failed_login_30d", "type": "int", "nullable": false, "pii": false},
    {"name": "consent_analytics", "type": "boolean", "nullable": false, "pii": false},
    {"name": "consent_ai_model", "type": "boolean", "nullable": false, "pii": false},
    {"name": "consent_marketing", "type": "boolean", "nullable": false, "pii": false},
    {"name": "data_quality_score", "type": "decimal(3,2)", "nullable": false, "pii": false, "note": "placeholder 1.00 in v1"}
  ]
}
```

---

## 14. Appendix: Glossary

- **CAR:** Customer Analytics Record
- **PII:** Personally Identifiable Information
- **GDPR:** General Data Protection Regulation
- **KYC:** Know Your Customer
- **SCD:** Slowly Changing Dimension
- **SLA:** Service Level Agreement
