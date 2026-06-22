# Mal Customer 360 & CAR Platform — Submission Document

**Date:** 2026-06-22  
**Context:** Mal — AI-native Islamic digital bank  
**Scope:** Foundational Customer 360 and Customer Analytics Record (CAR) platform for Q2 launch  
**Status:** Design Approved  

---

## 1. Executive Summary

This document consolidates the architecture, schema design, and sample code for Mal's unified Customer 360 and Customer Analytics Record (CAR) platform. The platform resolves fragmented customer data across **Salesforce (CRM)**, the **core banking platform**, and **Amplitude (mobile analytics)** into a single AWS-native data lakehouse. It supports both operational personalization use cases and AI/ML consumption, with GDPR-aligned consent controls and tiered PII access.

### Key Design Decisions

| Decision | Rationale |
|---|---|
| Lakehouse-first on AWS (S3 + Glue + Redshift Serverless) | Flexibility, scale, and ML readiness for 500K customers in Year 1 |
| Deterministic identity resolution for v1 launch | De-risks Q2 launch; probabilistic matching deferred to Days 61–90 |
| Explicit PII tiers (T0–T3) | Clear role-based access with masking, tokenization, and audit |
| Daily pseudonymized CAR snapshot | Primary AI/ML data product with <24h latency |
| Default-deny consent model | GDPR-aligned; only explicit `granted` consents enable inclusion |

---

## 2. Architecture

### 2.1 AWS Stack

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

### 2.2 Data Flow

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

### 2.3 S3 Zone Layout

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

## 3. Identity Resolution Strategy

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
- Initial weights: name+DOB 0.4, email 0.3, phone 0.3.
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

---

## 4. Entity-Relationship Diagrams

### 4.1 Customer 360 ERD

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

    PARTY {
        varchar mal_party_id PK
        varchar legal_name
        date date_of_birth
        varchar primary_email
        varchar primary_phone
        varchar primary_address
        varchar kyc_status
        timestamp kyc_updated_at
        varchar match_confidence
        boolean pep_flag
        int account_tenure_days
        timestamp created_at
        timestamp updated_at
    }

    PARTY_SOURCE_XREF {
        varchar mal_party_id FK
        varchar source_system
        varchar source_entity
        varchar source_id PK
        varchar source_record_hash
        timestamp linked_at
    }

    PARTY_ACCOUNT {
        varchar account_id PK
        varchar mal_party_id FK
        varchar account_type
        varchar shariah_product_code
        date open_date
        varchar status
        varchar currency
    }

    PARTY_CONTACT {
        varchar contact_id PK
        varchar mal_party_id FK
        varchar contact_type
        varchar value
        boolean verified
        timestamp valid_from
        timestamp valid_to
    }

    PARTY_CONSENT {
        varchar consent_id PK
        varchar mal_party_id FK
        varchar purpose
        varchar channel
        varchar status
        timestamp recorded_at
        varchar source_system
    }

    PARTY_RELATIONSHIP {
        varchar relationship_id PK
        varchar from_party_id FK
        varchar to_party_id FK
        varchar relationship_type
        date valid_from
        date valid_to
    }
```

### 4.2 CAR v1 ERD

```mermaid
erDiagram
    PARTY ||--|| CAR_DAILY : produces
    CAR_DAILY {
        string party_token
        date snapshot_date
        string match_confidence
        decimal avg_balance_30d
        int txn_count_30d
        decimal inflow_30d
        decimal outflow_30d
        int product_count
        int app_sessions_30d
        int unique_features_used_30d
        int last_login_days
        int support_tickets_30d
        string kyc_status
        boolean pep_flag
        int account_tenure_days
        int failed_login_30d
        boolean consent_analytics
        boolean consent_ai_model
        boolean consent_marketing
        decimal data_quality_score
    }
```

---

## 5. Sample SQL & Pseudocode

### 5.1 Identity Resolution Pseudocode (PySpark)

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

### 5.2 Customer 360 Schema DDL

```sql
CREATE SCHEMA IF NOT EXISTS customer_360;

CREATE TABLE IF NOT EXISTS customer_360.party (
    mal_party_id VARCHAR(36) PRIMARY KEY,
    legal_name VARCHAR(255),
    date_of_birth DATE,
    primary_email VARCHAR(255),
    primary_phone VARCHAR(50),
    primary_address VARCHAR(500),
    kyc_status VARCHAR(50),
    kyc_updated_at TIMESTAMP,
    match_confidence VARCHAR(20),
    pep_flag BOOLEAN,
    account_tenure_days INT,
    created_at TIMESTAMP DEFAULT GETDATE(),
    updated_at TIMESTAMP DEFAULT GETDATE()
)
DISTSTYLE KEY
DISTKEY (mal_party_id)
SORTKEY (mal_party_id, updated_at);

CREATE TABLE IF NOT EXISTS customer_360.party_source_xref (
    mal_party_id VARCHAR(36) REFERENCES customer_360.party(mal_party_id),
    source_system VARCHAR(50),
    source_entity VARCHAR(50),
    source_id VARCHAR(255),
    source_record_hash VARCHAR(64),
    linked_at TIMESTAMP DEFAULT GETDATE(),
    PRIMARY KEY (source_system, source_entity, source_id)
)
DISTSTYLE KEY
DISTKEY (mal_party_id)
SORTKEY (source_system, source_id);

CREATE TABLE IF NOT EXISTS customer_360.party_account (
    account_id VARCHAR(255) PRIMARY KEY,
    mal_party_id VARCHAR(36) REFERENCES customer_360.party(mal_party_id),
    account_type VARCHAR(50),
    shariah_product_code VARCHAR(50),
    open_date DATE,
    status VARCHAR(50),
    currency VARCHAR(3)
)
DISTSTYLE KEY
DISTKEY (mal_party_id)
SORTKEY (account_id);

CREATE TABLE IF NOT EXISTS customer_360.party_contact (
    contact_id VARCHAR(255) PRIMARY KEY,
    mal_party_id VARCHAR(36) REFERENCES customer_360.party(mal_party_id),
    contact_type VARCHAR(20),
    value VARCHAR(500),
    verified BOOLEAN,
    valid_from TIMESTAMP DEFAULT GETDATE(),
    valid_to TIMESTAMP
)
DISTSTYLE KEY
DISTKEY (mal_party_id)
SORTKEY (mal_party_id, valid_from);

CREATE TABLE IF NOT EXISTS customer_360.party_consent (
    consent_id VARCHAR(255) PRIMARY KEY,
    mal_party_id VARCHAR(36) REFERENCES customer_360.party(mal_party_id),
    purpose VARCHAR(50),
    channel VARCHAR(50),
    status VARCHAR(20),
    recorded_at TIMESTAMP DEFAULT GETDATE(),
    source_system VARCHAR(50)
)
DISTSTYLE KEY
DISTKEY (mal_party_id)
SORTKEY (mal_party_id, purpose, recorded_at);
```

### 5.3 Consent Summary DDL

```sql
CREATE SCHEMA IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.consent_summary (
    mal_party_id VARCHAR(36) PRIMARY KEY,
    consent_analytics BOOLEAN DEFAULT FALSE,
    consent_ai_model BOOLEAN DEFAULT FALSE,
    consent_marketing BOOLEAN DEFAULT FALSE,
    latest_consent_at TIMESTAMP
)
DISTSTYLE KEY
DISTKEY (mal_party_id)
SORTKEY (mal_party_id);
```

### 5.4 PII Tier Masking Views

```sql
-- T2 view: analysts see masked PII
CREATE OR REPLACE VIEW customer_360.v_party_t2 AS
SELECT
  mal_party_id,
  REGEXP_REPLACE(legal_name, '.', '*', 3, 20) AS legal_name,
  REGEXP_REPLACE(primary_email, '.+@', '***@') AS primary_email,
  REGEXP_REPLACE(primary_phone, '\d{4}$', '****') AS primary_phone,
  kyc_status,
  match_confidence
FROM customer_360.party;

-- T3 view: AI team sees tokens only
CREATE OR REPLACE VIEW analytics.v_car_t3 AS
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

### 5.5 CAR v1 Schema DDL

```sql
CREATE SCHEMA IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.car_daily (
    party_token VARCHAR(64) NOT NULL,
    snapshot_date DATE NOT NULL,
    match_confidence VARCHAR(20),
    avg_balance_30d DECIMAL(18,2),
    txn_count_30d INT,
    inflow_30d DECIMAL(18,2),
    outflow_30d DECIMAL(18,2),
    product_count INT,
    app_sessions_30d INT,
    unique_features_used_30d INT,
    last_login_days INT,
    support_tickets_30d INT DEFAULT 0 NOT NULL,
    kyc_status VARCHAR(50),
    pep_flag BOOLEAN,
    account_tenure_days INT,
    failed_login_30d INT DEFAULT 0 NOT NULL,
    consent_analytics BOOLEAN NOT NULL,
    consent_ai_model BOOLEAN NOT NULL,
    consent_marketing BOOLEAN NOT NULL,
    data_quality_score DECIMAL(3,2) DEFAULT 1.00 NOT NULL,
    PRIMARY KEY (party_token, snapshot_date)
)
DISTSTYLE KEY
DISTKEY (party_token)
SORTKEY (snapshot_date, party_token);
```

### 5.6 CAR v1 Population Logic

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

---

## 6. PII Access Tier Model

| Tier | Role Examples | Data Access | Masking |
|---|---|---|---|
| **T0 — Platform** | Data platform engineers | Raw S3, KMS, Glue scripts | Not a database tier; IAM + KMS + Lake Formation |
| **T1 — Privileged** | Fraud ops, KYC analysts | Full PII in `customer_360.party*` | Unmasked; full audit log |
| **T2 — Marketing/Analytics** | Growth analysts, product | Hashed IDs + masked contact info | Email/phone masked; name tokenized |
| **T3 — AI/ML** | Data scientists | Pseudonymized feature sets only | No direct PII; `party_token` only |

### Technical Controls

- **Lake Formation:** column-level grants on S3 and Redshift Spectrum.
- **Redshift dynamic data masking:** masks email/phone for T2 users automatically.
- **Pseudonymization:** `party_token = SHA-256(mal_party_id || daily_salt)`; reversible only by T0 via salt lookup in Secrets Manager.
- **Row filters:** consent flags restrict rows by purpose.
- **Audit:** all T1 access logged to `audit.pii_access_log`.

---

## 7. AI Team Data Interface

### Consumption Pattern

- **Primary:** Daily Parquet snapshot at `s3://mal-data-lake/curated/car/v1/snapshot_date=YYYY-MM-DD/`.
- **Secondary:** Redshift read-only role `role_ai_readonly` for ad-hoc exploration of pseudonymized marts.
- **Future:** SageMaker Feature Store for online inference.

### SLA Commitments

| Item | SLA |
|---|---|
| Daily CAR availability | 06:00 UTC |
| End-to-end latency | <24 hours |
| Schema stability | 30-day deprecation notice |
| Data quality | ≥99.5% rows pass validation |
| Failure notification | SNS alert within 15 minutes |

### Data Contract

- Schema documented in `car_schema_v1.json`.
- `snapshot_date` partition guarantees reproducible training sets.
- `party_token` is stable per day; salt rotation on request.
- PII columns are explicitly absent; any addition requires privacy review.

---

## 8. 30/60/90 Day Execution Plan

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

## 9. Data Quality & Error Handling

### Data Quality Checks

- Schema conformance for all incoming sources.
- Row count variance vs prior day: warning at ±20%, hard failure at ±50%.
- Duplicate `mal_party_id` detection.
- Null rate thresholds per column:
  - `mal_party_id`, `party_token`, `snapshot_date`: 0% null.
  - Financial features: ≤5% null.
  - Behavioral features: ≤15% null.
- **PII leakage detection:** column whitelist check, regex scan for email/phone/national ID, blocklist comparison. Any detection halts the pipeline and routes output to quarantine.

### Error Handling

| Scenario | Handling |
|---|---|
| Source delay | Step Functions wait + SNS alert; skip CAR if incomplete |
| Low-confidence identity clusters | Quarantine to `s3://mal-data-lake/quarantine/identity_low_confidence/` |
| PII leakage in CAR | Halt pipeline, alert, and quarantine output |
| SLA breach | CloudWatch alarm → PagerDuty |
| Consent withdrawal | Retroactively exclude from next CAR build |

---

## 10. Risks & Mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| Source systems have poor data quality | High | Start with deterministic matching; quarantine low-confidence clusters |
| Consent is incomplete at launch | High | Default to most restrictive; backfill consent capture |
| Tight Q2 deadline | High | Scope v1 to deterministic identity + core CAR features |
| PII leakage to AI team | Critical | Automated scans + row filters + tokenization |
| Scalability beyond 500K | Medium | Use S3 partitioning and Redshift sort keys; design for horizontal scale |

---

## 11. Success Criteria

- Customer 360 covers ≥95% of resolvable customers with high/medium confidence.
- CAR v1 available daily by 06:00 UTC with ≥99.5% data quality pass rate.
- PII access tiers enforced with zero leakage incidents.
- AI team can consume feature data via S3 and Redshift without direct PII access.
- Platform supports 500K customers in Year 1 with <24h data latency.

---

## 12. Deliverables Index

| Deliverable | Location |
|---|---|
| Full design spec | `docs/superpowers/specs/2026-06-22-customer-360-car-platform-design.md` |
| Implementation plan | `docs/superpowers/plans/2026-06-22-customer-360-car-platform-plan.md` |
| Consolidated submission | `docs/submission/MAL_CUSTOMER_360_SUBMISSION.md` (this document) |
| Identity resolution code | `src/identity_resolution/` |
| CAR code | `src/car/` |
| SQL DDL | `sql/ddl/` |
| PII tier views | `sql/views/pii_tier_views.sql` |
| Infrastructure stubs | `terraform/` |
| Data quality expectations | `data_quality/expectations/` |
