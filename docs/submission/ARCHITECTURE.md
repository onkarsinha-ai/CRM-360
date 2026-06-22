# Mal Customer 360 & CAR Platform Architecture

**Date:** 2026-06-22  
**Context:** Mal — AI-native Islamic digital bank  
**Scope:** Foundational Customer 360 and Customer Analytics Record (CAR) platform for Q2 launch  

---

## 1. Executive Summary

Mal's customer data is fragmented across Salesforce (CRM, marketing, support), the core banking platform (accounts, transactions, KYC), and Amplitude (mobile behavior). This design unifies that data into a single AWS-native data lakehouse that supports both operational personalization and AI/ML consumption.

**Key decisions**
- **Lakehouse-first on AWS** (S3 + Glue + Redshift Serverless) for flexibility, scale, and ML readiness.
- **Deterministic identity resolution for v1 launch** (national ID, email, phone, account number); probabilistic matching deferred to Days 61–90.
- **Explicit PII tiers** (T0–T3) with Lake Formation, dynamic masking, and tokenization.
- **Daily pseudonymized CAR snapshot** delivered as Parquet to S3 and exposed in Redshift.

**Scale target:** 500K customers in Year 1 with <24h data latency.

---

## 2. AWS Architecture

| Layer | Service | Purpose |
|---|---|---|
| Ingestion | AWS DMS | CDC/replicate Salesforce and core banking |
| Ingestion | Kinesis Data Firehose | Stream Amplitude events |
| Storage | S3 | Raw, curated, and export zones |
| Processing | AWS Glue (PySpark) | Cleansing, identity resolution, CAR generation |
| Analytics | Redshift Serverless | Customer 360 marts and ad-hoc SQL |
| Governance | Lake Formation + KMS | Column/row-level access, encryption |
| Metadata | RDS/Aurora PostgreSQL | Consent registry, audit log, config |
| Orchestration | Step Functions + EventBridge | Pipeline scheduling and failure handling |
| Monitoring | CloudWatch + SNS | SLA alerts and data quality notifications |

### Data Flow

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

### S3 Zone Layout

```
s3://mal-data-lake/
  raw/           # source-system landing
  curated/       # cleansed entity and CAR data
  exports/       # AI team deliverables
  quarantine/    # low-confidence identity and PII leakage
```

---

## 3. Identity Resolution

### 3.1 Matching Keys

| Priority | Key | Source(s) | Confidence |
|---|---|---|---|
| 1 | National ID / passport | Core banking KYC, Salesforce | High |
| 2 | Email | Salesforce, core banking, Amplitude | Medium-High |
| 3 | Mobile phone | Core banking, Salesforce | Medium-High |
| 4 | Account number | Core banking → Salesforce | High |
| 5 | Device ID / Advertising ID | Amplitude | Medium |
| 6 | Name + DOB (fuzzy) | Core banking, Salesforce | Low |

### 3.2 Matching Strategy

**Pass 1: Deterministic (v1 launch scope)**
- Exact match on national ID, account number, email, and mobile phone.
- Each connected component receives a `mal_party_id`.
- Sets `match_confidence = high`.

**Pass 2: Probabilistic (post-launch, Days 61–90)**
- For records not resolved by Pass 1, run weighted fuzzy matching on name + DOB + phone/email.
- Candidate tooling: Spark GraphX or `splink`.
- Threshold: match score ≥0.85 for medium confidence; <0.85 quarantined for manual review.

### 3.3 Survivorship Rules

| Attribute | Source of Truth | Tie-breaker |
|---|---|---|
| Legal name | Core banking KYC | Most recent KYC date |
| Email | Salesforce | Most recently verified |
| Mobile phone | Core banking | Most recent update |
| Address | Core banking KYC | Most recent KYC |
| Marketing consent | Salesforce | Latest timestamp |
| Account data | Core banking | — |

### 3.4 Golden Record

- Each resolved cluster is assigned a `mal_party_id` (UUIDv7, time-sortable).
- Source IDs are retained in `party_source_xref` for lineage.
- Match confidence and match timestamp are persisted.
- Source system IDs are never discarded.

### 3.5 Pseudocode

```python
# Normalize keys
crm = crm.withColumn("email_key", norm("email")) \
         .withColumn("phone_key", norm("phone"))
bank_customer = bank_customer.withColumn("email_key", norm("email")) \
                             .withColumn("phone_key", norm("phone"))

# Deterministic edges
edges = (
    crm.join(bank_customer, on="national_id", how="inner")
       .selectExpr("crm.source_id as src_a", "bank_customer.source_id as src_b",
                   "'national_id' as match_key", "1.0 as score")
    .unionByName(
    crm.join(bank_customer, on="email_key", how="inner")
       .selectExpr("crm.source_id as src_a", "bank_customer.source_id as src_b",
                   "'email' as match_key", "0.9 as score"))
    .unionByName(
    crm.join(bank_customer, on="phone_key", how="inner")
       .selectExpr("crm.source_id as src_a", "bank_customer.source_id as src_b",
                   "'phone' as match_key", "0.9 as score"))
)

# Connected components → cluster_id, then assign mal_party_id
clusters = connected_components(edges)
party = clusters.withColumn("mal_party_id", generate_uuid())

# Apply survivorship rules
golden = party.join(all_sources, "source_id").groupBy("mal_party_id").agg(
    first_by_recency("legal_name", "kyc_updated_at").alias("legal_name"),
    first_by_recency("email", "email_verified_at").alias("email"),
    first_by_recency("phone", "phone_updated_at").alias("phone"),
    max("match_confidence").alias("match_confidence")
)

golden.write.mode("overwrite").saveAsTable("curated.party")
```

---

## 4. Customer 360 Schema

### 4.1 Core Entities

| Entity | Purpose |
|---|---|
| `party` | Golden record; one row per resolved customer |
| `party_source_xref` | Lineage from `mal_party_id` to source system IDs |
| `party_account` | Banking accounts owned by the party |
| `party_contact` | Contact points (email, phone, address), SCD Type 2 |
| `party_consent` | Consent grants/withdrawals by purpose and channel |
| `party_relationship` | Household, business, authorized-user relationships |

### 4.2 Key Data Marts

- **`mart_customer_profile`:** one row per `mal_party_id`, latest golden attributes, consent flags, and match confidence.
- **`mart_customer_engagement`:** aggregated Salesforce + Amplitude interactions.
- **`mart_customer_financial`:** balances, transaction counts, product holdings.

### 4.3 Entity-Relationship Diagram

See `mal_customer360_car_erd.png` for the combined Customer 360 + CAR ERD.

---

## 5. PII Access Tier Model

### 5.1 Tier Definitions

| Tier | Role Examples | Data Access | Masking |
|---|---|---|---|
| **T0 — Platform** | Data platform engineers | Raw S3, KMS, Glue scripts | IAM + KMS + Lake Formation |
| **T1 — Privileged** | Fraud ops, KYC analysts | Full PII in `customer_360.party*` | Unmasked; full audit log |
| **T2 — Marketing/Analytics** | Growth analysts, product | Hashed IDs + masked contact info | Email/phone masked; name tokenized |
| **T3 — AI/ML** | Data scientists | Pseudonymized feature sets only | No direct PII; `party_token` only |

### 5.2 Technical Controls

- **Lake Formation:** column-level grants on S3 and Redshift Spectrum for T1/T2/T3.
- **Redshift dynamic data masking:** masks email/phone for T2 users automatically.
- **Pseudonymization:** `party_token = SHA-256(mal_party_id || daily_salt)`; reversible only by T0 via salt lookup in Secrets Manager.
- **Row filters:** consent flags restrict rows by purpose.
- **Audit:** all T1 access logged to `audit.pii_access_log`.

### 5.3 Sample Masking Views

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

## 6. CAR v1 Schema

### 6.1 Definition

The Customer Analytics Record (CAR) is a daily, pseudonymized feature record: one row per `mal_party_id` per day. It is the primary data product for the AI team’s credit scoring and fraud models.

### 6.2 Schema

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
| unique_features_used_30d | INT | Distinct features used |
| last_login_days | INT | Days since last successful login |
| support_tickets_30d | INT | Support cases raised |
| kyc_status | VARCHAR(50) | KYC status |
| pep_flag | BOOLEAN | Politically exposed person |
| account_tenure_days | INT | Days since first account opening |
| failed_login_30d | INT | Failed login attempts |
| consent_analytics | BOOLEAN | |
| consent_ai_model | BOOLEAN | |
| consent_marketing | BOOLEAN | |
| data_quality_score | DECIMAL(3,2) | Placeholder 1.00 in v1 |

### 6.3 Population Logic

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
  SELECT x.mal_party_id, COUNT(*) AS support_tickets_30d
  FROM customer_360.party_source_xref x
  JOIN raw.salesforce_case sc ON x.source_id = sc.contact_id AND x.source_system = 'salesforce'
  WHERE sc.created_date BETWEEN CURRENT_DATE - INTERVAL '30 days' AND CURRENT_DATE - INTERVAL '1 day'
  GROUP BY x.mal_party_id
),
login_features AS (
  SELECT u.mal_party_id, COUNT(*) AS failed_login_30d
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
  f.avg_balance_30d, f.txn_count_30d, f.inflow_30d, f.outflow_30d, f.product_count,
  b.app_sessions_30d, b.unique_features_used_30d, sl.last_login_days,
  COALESCE(sf.support_tickets_30d, 0) AS support_tickets_30d,
  p.kyc_status, p.pep_flag, p.account_tenure_days,
  COALESCE(lf.failed_login_30d, 0) AS failed_login_30d,
  c.consent_analytics, c.consent_ai_model, c.consent_marketing,
  1.00 AS data_quality_score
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

### 6.4 Refresh Cadence

- **Daily batch** starts at 02:00 UTC after all source loads complete.
- **Target completion:** 06:00 UTC.
- **Latency SLA:** <24 hours from end of source day.
- **Backfill:** idempotent by `snapshot_date`.

---

## 7. AI Team Data Interface

### 7.1 Consumption Pattern

- **Primary:** Daily Parquet snapshot at `s3://mal-data-lake/curated/car/v1/snapshot_date=YYYY-MM-DD/`.
- **Secondary:** Redshift read-only role `role_ai_readonly` for ad-hoc exploration of pseudonymized marts.
- **Future:** SageMaker Feature Store for online inference.

### 7.2 SLA Commitments

| Item | SLA |
|---|---|
| Daily CAR availability | 06:00 UTC |
| End-to-end latency | <24 hours |
| Schema stability | 30-day deprecation notice |
| Data quality | ≥99.5% rows pass validation |
| Failure notification | SNS alert within 15 minutes |

### 7.3 Data Contract

- Schema documented in `car_schema_v1.json`.
- `snapshot_date` partition guarantees reproducible training sets.
- `party_token` is stable per day; salt rotation on request.
- PII columns are explicitly absent; any addition requires privacy review.

---

## 8. 30/60/90 Day Execution Plan

### Days 1–30: Launch-Critical Foundation

- Provision AWS accounts, S3 zones, KMS, Redshift Serverless, RDS/Aurora.
- Build ingestion: DMS for Salesforce/core banking, Firehose for Amplitude.
- Implement deterministic identity resolution and golden record v1.
- Create `party`, `party_account`, `party_contact`, `party_consent` tables.
- Establish T0/T1/T2/T3 access controls and consent registry.

### Days 31–60: CAR v1 + AI Interface

- Build transaction and behavioral aggregation Glue jobs.
- Implement CAR v1 schema and daily refresh.
- Deliver S3 Parquet exports + Redshift read-only role to AI team.
- Add data quality checks and PII leakage scans.
- Build marketing/engagement marts and SLA monitoring.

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

## 9. Risks & Mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| Source systems have poor data quality | High | Start with deterministic matching; quarantine low-confidence clusters |
| Consent is incomplete at launch | High | Default to most restrictive; backfill consent capture |
| Tight Q2 deadline | High | Scope v1 to deterministic identity + core CAR features |
| PII leakage to AI team | Critical | Automated scans + row filters + tokenization |
| Scalability beyond 500K | Medium | Use S3 partitioning and Redshift sort keys |

---

## 10. Success Criteria

- Customer 360 covers ≥95% of resolvable customers with high/medium confidence.
- CAR v1 available daily by 06:00 UTC with ≥99.5% data quality pass rate.
- PII access tiers enforced with zero leakage incidents.
- AI team can consume feature data via S3 and Redshift without direct PII access.
- Platform supports 500K customers in Year 1 with <24h data latency.
