# Customer 360 & CAR Platform Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a production-ready submission package for Mal's Customer 360 and CAR platform assessment, including working identity-resolution code, SQL DDL, infrastructure-as-code stubs, data-quality checks, and final polished deliverables.

**Architecture:** A modular Python package implements deterministic identity resolution and CAR feature engineering. SQL DDL scripts define the Customer 360 and CAR schemas. Terraform stubs provision the AWS lakehouse foundation. Great Expectations suites validate the CAR output. All artifacts are wired together by a clear README.

**Tech Stack:** Python 3.12, pytest, pandas, Terraform (AWS provider), Redshift SQL, Great Expectations, Node.js + Mermaid CLI for ERD rendering.

---

## File Structure

```
crm-360/
├── README.md                                    # Submission overview and runbook
├── pyproject.toml                               # Python project config
├── requirements.txt                             # Runtime dependencies
├── requirements-dev.txt                         # Test/dev dependencies
├── .gitignore
├── docs/
│   ├── superpowers/
│   │   ├── specs/2026-06-22-customer-360-car-platform-design.md
│   │   └── plans/2026-06-22-customer-360-car-platform-plan.md
│   ├── erd/
│   │   ├── customer_360_erd.svg                 # Rendered ERD
│   │   └── car_erd.svg                          # Rendered CAR ERD
│   └── submission/
│       └── MAL_CUSTOMER_360_SUBMISSION.md       # Consolidated assessment deliverables
├── src/
│   ├── __init__.py
│   ├── identity_resolution/
│   │   ├── __init__.py
│   │   ├── normalizer.py                        # Key normalization
│   │   ├── matcher.py                           # Deterministic matching
│   │   ├── survivor.py                          # Survivorship rules
│   │   └── golden_record.py                     # Golden record builder
│   └── car/
│       ├── __init__.py
│       ├── aggregator.py                        # Feature aggregations
│       └── pseudonymizer.py                     # party_token generation
├── sql/
│   ├── ddl/
│   │   ├── customer_360_schema.sql
│   │   ├── car_schema.sql
│   │   └── consent_summary.sql
│   └── views/
│       └── pii_tier_views.sql
├── terraform/
│   ├── main.tf
│   ├── variables.tf
│   ├── outputs.tf
│   ├── s3.tf
│   ├── glue.tf
│   ├── redshift.tf
│   ├── iam.tf
│   └── kms.tf
├── data_quality/
│   └── expectations/
│       ├── car_expectations.json
│       └── car_schema_v1.json
└── tests/
    ├── __init__.py
    ├── conftest.py                              # Shared fixtures
    ├── identity_resolution/
    │   ├── test_normalizer.py
    │   ├── test_matcher.py
    │   ├── test_survivor.py
    │   └── test_golden_record.py
    └── car/
        ├── test_aggregator.py
        └── test_pseudonymizer.py
```

---

## Task 1: Bootstrap Project Structure

**Files:**
- Create: `pyproject.toml`
- Create: `requirements.txt`
- Create: `requirements-dev.txt`
- Create: `.gitignore`
- Create: `README.md` (skeleton)

- [ ] **Step 1: Create `pyproject.toml`**

```toml
[build-system]
requires = ["setuptools>=61.0", "wheel"]
build-backend = "setuptools.build_meta"

[project]
name = "mal-customer-360"
version = "0.1.0"
description = "Customer 360 and CAR platform for Mal"
requires-python = ">=3.12"
dependencies = [
    "pandas>=2.2.0",
    "pyarrow>=15.0.0",
    "networkx>=3.2",
]

[project.optional-dependencies]
dev = [
    "pytest>=8.0.0",
    "pytest-cov>=4.1.0",
    "ruff>=0.3.0",
    "mypy>=1.8.0",
]

[tool.setuptools.packages.find]
where = ["src"]

[tool.pytest.ini_options]
testpaths = ["tests"]
pythonpath = ["src"]

[tool.ruff]
line-length = 100
select = ["E", "F", "I", "N", "W", "UP"]

[tool.mypy]
python_version = "3.12"
strict = true
```

- [ ] **Step 2: Create `requirements.txt`**

```text
pandas>=2.2.0
pyarrow>=15.0.0
networkx>=3.2
```

- [ ] **Step 3: Create `requirements-dev.txt`**

```text
-r requirements.txt
pytest>=8.0.0
pytest-cov>=4.1.0
ruff>=0.3.0
mypy>=1.8.0
```

- [ ] **Step 4: Create `.gitignore`**

```text
__pycache__/
*.py[cod]
*.egg-info/
.pytest_cache/
.mypy_cache/
.ruff_cache/
.terraform/
*.tfstate
*.tfstate.*
.venv/
venv/
.env
.DS_Store
```

- [ ] **Step 5: Create `README.md` skeleton**

```markdown
# Mal Customer 360 & CAR Platform

Assessment submission for the Senior Data Engineer role.

## Deliverables

- Architecture document: `docs/superpowers/specs/2026-06-22-customer-360-car-platform-design.md`
- ERD diagrams: `docs/erd/`
- Consolidated submission: `docs/submission/MAL_CUSTOMER_360_SUBMISSION.md`
- Identity resolution code: `src/identity_resolution/`
- SQL DDL: `sql/ddl/`
- Infrastructure stubs: `terraform/`
- Data quality expectations: `data_quality/expectations/`

## Quick Start

```bash
python -m venv .venv
source .venv/bin/activate  # or .venv\Scripts\activate on Windows
pip install -r requirements-dev.txt
pytest
```

## Project Structure

See `docs/superpowers/plans/2026-06-22-customer-360-car-platform-plan.md` for the implementation plan.
```

- [ ] **Step 6: Run lint/format check**

Run: `ruff check .`
Expected: PASS (no files yet)

- [ ] **Step 7: Commit**

```bash
git add pyproject.toml requirements.txt requirements-dev.txt .gitignore README.md
git commit -m "chore: bootstrap project structure"
```

---

## Task 2: Implement Key Normalizer

**Files:**
- Create: `src/identity_resolution/normalizer.py`
- Create: `tests/identity_resolution/test_normalizer.py`

- [ ] **Step 1: Write the failing test**

```python
# tests/identity_resolution/test_normalizer.py
import pytest
from identity_resolution.normalizer import normalize_email, normalize_phone


def test_normalize_email_lowercase_and_trim():
    assert normalize_email("  John.Doe@Example.com  ") == "john.doe@example.com"


def test_normalize_phone_strips_non_numeric():
    assert normalize_phone("+1 (555) 123-4567") == "15551234567"


def test_normalize_phone_preserves_leading_zero_in_international():
    assert normalize_phone("+44 07700 900001") == "4407700900001"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/identity_resolution/test_normalizer.py -v`
Expected: FAIL with "ModuleNotFoundError: No module named 'identity_resolution'"

- [ ] **Step 3: Write minimal implementation**

```python
# src/identity_resolution/normalizer.py
import re


def normalize_email(email: str | None) -> str | None:
    """Lowercase and strip whitespace from an email address."""
    if email is None:
        return None
    return email.strip().lower()


def normalize_phone(phone: str | None) -> str | None:
    """Strip all non-numeric characters from a phone number."""
    if phone is None:
        return None
    return re.sub(r"\D", "", phone)
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/identity_resolution/test_normalizer.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/identity_resolution/normalizer.py tests/identity_resolution/test_normalizer.py
git commit -m "feat: add key normalizer for identity resolution"
```

---

## Task 3: Implement Deterministic Matcher

**Files:**
- Create: `src/identity_resolution/matcher.py`
- Create: `tests/identity_resolution/test_matcher.py`

- [ ] **Step 1: Write the failing test**

```python
# tests/identity_resolution/test_matcher.py
import pandas as pd
from identity_resolution.matcher import deterministic_match


def test_matches_by_national_id():
    crm = pd.DataFrame({
        "source_id": ["crm-1"],
        "national_id": ["ID123"],
        "email": ["a@example.com"],
        "phone": ["+1 555 0001"],
    })
    banking = pd.DataFrame({
        "source_id": ["bank-1"],
        "national_id": ["ID123"],
        "email": ["a@work.com"],
        "phone": ["+1 555 0002"],
    })
    edges = deterministic_match(crm, banking)
    assert len(edges) == 1
    pair = {(edges.iloc[0]["src_a"], edges.iloc[0]["src_b"])}
    assert pair == {("crm-1", "bank-1")}


def test_no_match_when_keys_differ():
    crm = pd.DataFrame({
        "source_id": ["crm-1"],
        "national_id": ["ID123"],
        "email": ["a@example.com"],
        "phone": ["+1 555 0001"],
    })
    banking = pd.DataFrame({
        "source_id": ["bank-2"],
        "national_id": ["ID999"],
        "email": ["b@example.com"],
        "phone": ["+1 555 9999"],
    })
    edges = deterministic_match(crm, banking)
    assert edges.empty
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/identity_resolution/test_matcher.py -v`
Expected: FAIL with "ImportError"

- [ ] **Step 3: Write minimal implementation**

```python
# src/identity_resolution/matcher.py
import pandas as pd
from identity_resolution.normalizer import normalize_email, normalize_phone


def _prep(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    out["email_norm"] = out["email"].apply(normalize_email)
    out["phone_norm"] = out["phone"].apply(normalize_phone)
    return out


def deterministic_match(
    crm: pd.DataFrame,
    banking: pd.DataFrame,
    match_keys: list[str] | None = None,
) -> pd.DataFrame:
    """Return edge pairs matched deterministically on selected keys."""
    keys = match_keys or ["national_id", "email_norm", "phone_norm"]
    crm_p = _prep(crm)
    bank_p = _prep(banking)

    edges: list[pd.DataFrame] = []
    for key in keys:
        joined = crm_p.merge(
            bank_p,
            on=key,
            how="inner",
            suffixes=("_crm", "_bank"),
        )
        if joined.empty:
            continue
        edges.append(
            joined[["source_id_crm", "source_id_bank"]].rename(
                columns={"source_id_crm": "src_a", "source_id_bank": "src_b"}
            ).assign(match_key=key, score=1.0)
        )

    if not edges:
        return pd.DataFrame(columns=["src_a", "src_b", "match_key", "score"])
    return pd.concat(edges, ignore_index=True).drop_duplicates(subset=["src_a", "src_b"])
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/identity_resolution/test_matcher.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/identity_resolution/matcher.py tests/identity_resolution/test_matcher.py
git commit -m "feat: add deterministic identity matcher"
```

---

## Task 4: Implement Survivorship Rules

**Files:**
- Create: `src/identity_resolution/survivor.py`
- Create: `tests/identity_resolution/test_survivor.py`

- [ ] **Step 1: Write the failing test**

```python
# tests/identity_resolution/test_survivor.py
import pandas as pd
from identity_resolution.survivor import apply_survivorship


def test_legal_name_from_most_recent_kyc():
    records = pd.DataFrame({
        "source_system": ["banking", "salesforce"],
        "legal_name": ["John Doe", "Jon Doe"],
        "kyc_updated_at": ["2024-01-02", "2024-01-01"],
        "email_verified_at": [None, None],
        "phone_updated_at": [None, None],
    })
    result = apply_survivorship(records)
    assert result["legal_name"] == "John Doe"


def test_email_from_salesforce_if_more_recently_verified():
    records = pd.DataFrame({
        "source_system": ["banking", "salesforce"],
        "email": ["old@bank.com", "new@sf.com"],
        "kyc_updated_at": [None, None],
        "email_verified_at": ["2024-01-01", "2024-01-02"],
        "phone_updated_at": [None, None],
    })
    result = apply_survivorship(records)
    assert result["email"] == "new@sf.com"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/identity_resolution/test_survivor.py -v`
Expected: FAIL with "ImportError"

- [ ] **Step 3: Write minimal implementation**

```python
# src/identity_resolution/survivor.py
from __future__ import annotations

import pandas as pd


def _latest_by_date(df: pd.DataFrame, value_col: str, date_col: str) -> str | None:
    subset = df[[value_col, date_col]].dropna(subset=[value_col, date_col])
    if subset.empty:
        non_null = df[value_col].dropna()
        return non_null.iloc[0] if not non_null.empty else None
    latest = subset.sort_values(date_col, ascending=False).iloc[0]
    return latest[value_col]


def apply_survivorship(records: pd.DataFrame) -> dict[str, object]:
    """Apply survivorship rules to a cluster of source records."""
    return {
        "legal_name": _latest_by_date(records, "legal_name", "kyc_updated_at"),
        "email": _latest_by_date(records, "email", "email_verified_at"),
        "phone": _latest_by_date(records, "phone", "phone_updated_at"),
    }
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/identity_resolution/test_survivor.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/identity_resolution/survivor.py tests/identity_resolution/test_survivor.py
git commit -m "feat: add survivorship rules for golden records"
```

---

## Task 5: Implement Golden Record Builder

**Files:**
- Create: `src/identity_resolution/golden_record.py`
- Create: `tests/identity_resolution/test_golden_record.py`

- [ ] **Step 1: Write the failing test**

```python
# tests/identity_resolution/test_golden_record.py
import pandas as pd
from identity_resolution.golden_record import build_golden_records


def test_builds_one_golden_record_per_cluster():
    edges = pd.DataFrame({
        "src_a": ["crm-1", "crm-2"],
        "src_b": ["bank-1", "bank-2"],
        "match_key": ["national_id", "email_norm"],
        "score": [1.0, 1.0],
    })
    sources = pd.DataFrame({
        "source_id": ["crm-1", "bank-1", "crm-2", "bank-2"],
        "source_system": ["salesforce", "banking", "salesforce", "banking"],
        "legal_name": ["John Doe", "John Doe", "Jane Doe", "Jane Doe"],
        "email": ["john@example.com", "john@bank.com", "jane@example.com", "jane@bank.com"],
        "kyc_updated_at": [None, "2024-01-02", None, "2024-01-03"],
        "email_verified_at": ["2024-01-02", None, "2024-01-03", None],
        "phone_updated_at": [None, None, None, None],
    })
    golden = build_golden_records(edges, sources)
    assert len(golden) == 2
    assert "mal_party_id" in golden.columns
    assert golden["match_confidence"].iloc[0] == "high"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/identity_resolution/test_golden_record.py -v`
Expected: FAIL with "ImportError"

- [ ] **Step 3: Write minimal implementation**

```python
# src/identity_resolution/golden_record.py
from __future__ import annotations

import uuid
from datetime import datetime, timezone

import networkx as nx
import pandas as pd

from identity_resolution.survivor import apply_survivorship


def _connected_components(edges: pd.DataFrame) -> list[set[str]]:
    graph = nx.Graph()
    for _, row in edges.iterrows():
        graph.add_edge(row["src_a"], row["src_b"])
    return [c for c in nx.connected_components(graph) if len(c) > 0]


def build_golden_records(
    edges: pd.DataFrame,
    sources: pd.DataFrame,
) -> pd.DataFrame:
    """Build golden records from deterministic match edges and source records."""
    components = _connected_components(edges)
    source_index = sources.set_index("source_id")

    records: list[dict[str, object]] = []
    for component in components:
        cluster_records = source_index.loc[list(component)].reset_index()
        survivor_values = apply_survivorship(cluster_records)
        records.append({
            "mal_party_id": str(uuid.uuid7()),
            "legal_name": survivor_values["legal_name"],
            "email": survivor_values["email"],
            "phone": survivor_values["phone"],
            "match_confidence": "high",
            "created_at": datetime.now(timezone.utc),
            "updated_at": datetime.now(timezone.utc),
        })

    return pd.DataFrame(records)
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/identity_resolution/test_golden_record.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/identity_resolution/golden_record.py tests/identity_resolution/test_golden_record.py
git commit -m "feat: add golden record builder"
```

---

## Task 6: Implement CAR Pseudonymizer

**Files:**
- Create: `src/car/pseudonymizer.py`
- Create: `tests/car/test_pseudonymizer.py`

- [ ] **Step 1: Write the failing test**

```python
# tests/car/test_pseudonymizer.py
from car.pseudonymizer import generate_party_token


def test_token_is_deterministic_for_same_party_and_salt():
    t1 = generate_party_token("party-123", "salt-abc")
    t2 = generate_party_token("party-123", "salt-abc")
    assert t1 == t2
    assert len(t1) == 64  # SHA-256 hex


def test_token_differs_with_different_salt():
    t1 = generate_party_token("party-123", "salt-abc")
    t2 = generate_party_token("party-123", "salt-xyz")
    assert t1 != t2
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/car/test_pseudonymizer.py -v`
Expected: FAIL with "ImportError"

- [ ] **Step 3: Write minimal implementation**

```python
# src/car/pseudonymizer.py
import hashlib


def generate_party_token(mal_party_id: str, salt: str) -> str:
    """Generate a deterministic, pseudonymized party token.

    Uses SHA-256 over "mal_party_id:salt" (colon delimiter chosen for clarity
    and to avoid collisions with values containing the salt).
    """
    return hashlib.sha256(f"{mal_party_id}:{salt}".encode("utf-8")).hexdigest()
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/car/test_pseudonymizer.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/car/pseudonymizer.py tests/car/test_pseudonymizer.py
git commit -m "feat: add CAR party token pseudonymizer"
```

---

## Task 7: Implement CAR Aggregators

**Files:**
- Create: `src/car/aggregator.py`
- Create: `tests/car/test_aggregator.py`

- [ ] **Step 1: Write the failing tests**

```python
# tests/car/test_aggregator.py
import pandas as pd
import pytest
from car.aggregator import aggregate_financial_features, aggregate_behavioral_features


def test_financial_aggregations():
    # avg_balance_30d here is a simplified mean-of-transactions placeholder.
    # True daily-balance average requires end-of-day balance snapshots.
    transactions = pd.DataFrame({
        "account_id": ["acc-1", "acc-1", "acc-2"],
        "mal_party_id": ["p1", "p1", "p1"],
        "txn_type": ["credit", "debit", "credit"],
        "amount": [100.0, 30.0, 50.0],
        "txn_date": pd.to_datetime(["2024-01-01", "2024-01-02", "2024-01-03"]),
    })
    accounts = pd.DataFrame({
        "account_id": ["acc-1", "acc-2"],
        "mal_party_id": ["p1", "p1"],
    })
    result = aggregate_financial_features(transactions, accounts, as_of="2024-02-01")
    assert len(result) == 1
    row = result.iloc[0]
    assert row["txn_count_30d"] == 3
    assert row["avg_balance_30d"] == pytest.approx(60.0, 0.01)
    assert row["inflow_30d"] == 150.0
    assert row["outflow_30d"] == 30.0
    assert row["product_count"] == 2


def test_behavioral_aggregations():
    events = pd.DataFrame({
        "mal_party_id": ["p1", "p1", "p1"],
        "event_name": ["login_success", "feature_used", "login_success"],
        "event_date": pd.to_datetime(["2024-01-01", "2024-01-02", "2024-01-05"]),
    })
    result = aggregate_behavioral_features(events, as_of="2024-02-01")
    assert len(result) == 1
    row = result.iloc[0]
    assert row["app_sessions_30d"] == 3
    assert row["unique_features_used_30d"] == 2
    assert row["last_login_days"] == 27
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `pytest tests/car/test_aggregator.py -v`
Expected: FAIL with "ImportError"

- [ ] **Step 3: Write minimal implementation**

```python
# src/car/aggregator.py
from __future__ import annotations

from datetime import datetime, timedelta

import pandas as pd


def aggregate_financial_features(
    transactions: pd.DataFrame,
    accounts: pd.DataFrame,
    as_of: str | datetime,
    lookback_days: int = 30,
) -> pd.DataFrame:
    """Aggregate financial features for CAR over a lookback window.

    Note: avg_balance_30d is a simplified placeholder using mean transaction
    amount. The true "average daily balance" requires end-of-day balance
    snapshots from the core banking system and will be refined in v2.
    """
    as_of_dt = pd.to_datetime(as_of)
    start = as_of_dt - timedelta(days=lookback_days)

    filtered = transactions[
        (transactions["txn_date"] >= start) & (transactions["txn_date"] <= as_of_dt)
    ].copy()

    counts = filtered.groupby("mal_party_id").agg(
        avg_balance_30d=("amount", "mean"),
        txn_count_30d=("amount", "count"),
    ).reset_index()

    inflow = (
        filtered[filtered["txn_type"] == "credit"]
        .groupby("mal_party_id")["amount"]
        .sum()
        .reset_index(name="inflow_30d")
    )

    outflow = (
        filtered[filtered["txn_type"] == "debit"]
        .groupby("mal_party_id")["amount"]
        .sum()
        .reset_index(name="outflow_30d")
    )

    product_count = accounts.groupby("mal_party_id").size().reset_index(name="product_count")

    result = counts.merge(inflow, on="mal_party_id", how="left")
    result = result.merge(outflow, on="mal_party_id", how="left")
    result = result.merge(product_count, on="mal_party_id", how="left")
    return result.fillna({"inflow_30d": 0.0, "outflow_30d": 0.0})


def aggregate_behavioral_features(
    events: pd.DataFrame,
    as_of: str | datetime,
    lookback_days: int = 30,
) -> pd.DataFrame:
    """Aggregate behavioral features from Amplitude-style events."""
    as_of_dt = pd.to_datetime(as_of)
    start = as_of_dt - timedelta(days=lookback_days)

    filtered = events[
        (events["event_date"] >= start) & (events["event_date"] <= as_of_dt)
    ].copy()

    sessions = filtered.groupby("mal_party_id").agg(
        app_sessions_30d=("event_name", "count"),
        unique_features_used_30d=("event_name", "nunique"),
    ).reset_index()

    last_login = (
        filtered[filtered["event_name"] == "login_success"]
        .groupby("mal_party_id")["event_date"]
        .max()
        .reset_index(name="last_login_date")
    )
    last_login["last_login_days"] = (as_of_dt - last_login["last_login_date"]).dt.days

    return sessions.merge(last_login[["mal_party_id", "last_login_days"]], on="mal_party_id", how="left")
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/car/test_aggregator.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/car/aggregator.py tests/car/test_aggregator.py
git commit -m "feat: add CAR financial and behavioral feature aggregators"
```

---

## Task 8: Create Customer 360 SQL DDL

**Files:**
- Create: `sql/ddl/customer_360_schema.sql`
- Create: `sql/ddl/consent_summary.sql`

- [ ] **Step 1: Write `sql/ddl/customer_360_schema.sql`**

```sql
-- Customer 360 schema for Redshift
-- Note: Redshift accepts FOREIGN KEY syntax but does not enforce referential
-- integrity. Constraints are informational; enforcement lives in ETL.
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

CREATE TABLE IF NOT EXISTS customer_360.party_relationship (
    relationship_id VARCHAR(255) PRIMARY KEY,
    from_party_id VARCHAR(36) REFERENCES customer_360.party(mal_party_id),
    to_party_id VARCHAR(36) REFERENCES customer_360.party(mal_party_id),
    relationship_type VARCHAR(50),
    valid_from DATE,
    valid_to DATE
)
DISTSTYLE KEY
DISTKEY (from_party_id)
SORTKEY (from_party_id, to_party_id);
```

- [ ] **Step 2: Write `sql/ddl/consent_summary.sql`**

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

- [ ] **Step 3: Validate SQL syntax (manual/static review)**

Run: `python -c "import pathlib; print(pathlib.Path('sql/ddl/customer_360_schema.sql').read_text()[:200])"`
Expected: Prints first 200 characters of the SQL file.

- [ ] **Step 4: Commit**

```bash
git add sql/ddl/customer_360_schema.sql sql/ddl/consent_summary.sql
git commit -m "feat: add Customer 360 and consent summary DDL"
```

---

## Task 9: Create CAR SQL DDL

**Files:**
- Create: `sql/ddl/car_schema.sql`

- [ ] **Step 1: Write `sql/ddl/car_schema.sql`**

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

- [ ] **Step 2: Commit**

```bash
git add sql/ddl/car_schema.sql
git commit -m "feat: add CAR v1 DDL"
```

---

## Task 10: Create PII Tier Views SQL

**Files:**
- Create: `sql/views/pii_tier_views.sql`

- [ ] **Step 1: Write `sql/views/pii_tier_views.sql`**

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

- [ ] **Step 2: Commit**

```bash
git add sql/views/pii_tier_views.sql
git commit -m "feat: add PII tier masking views"
```

---

## Task 11: Create Terraform Infrastructure Stubs

**Files:**
- Create: `terraform/main.tf`
- Create: `terraform/variables.tf`
- Create: `terraform/s3.tf`
- Create: `terraform/glue.tf`
- Create: `terraform/redshift.tf`
- Create: `terraform/iam.tf`
- Create: `terraform/kms.tf`
- Create: `terraform/outputs.tf`

- [ ] **Step 1: Write `terraform/main.tf`**

```hcl
terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}
```

- [ ] **Step 2: Write `terraform/variables.tf`**

```hcl
variable "aws_region" {
  description = "AWS region"
  type        = string
  default     = "eu-west-1"
}

variable "project_name" {
  description = "Project name for resource naming"
  type        = string
  default     = "mal-customer-360"
}

variable "environment" {
  description = "Deployment environment"
  type        = string
  default     = "prod"
}

variable "redshift_admin_password" {
  description = "Admin password for Redshift Serverless"
  type        = string
  sensitive   = true
}
```

- [ ] **Step 3: Write `terraform/s3.tf`**

```hcl
resource "aws_s3_bucket" "data_lake" {
  bucket = "${var.project_name}-${var.environment}-data-lake"
}

resource "aws_s3_bucket_versioning" "data_lake" {
  bucket = aws_s3_bucket.data_lake.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "data_lake" {
  bucket = aws_s3_bucket.data_lake.id

  rule {
    id     = "raw-zone-transition"
    status = "Enabled"

    filter {
      prefix = "raw/"
    }

    transition {
      days          = 90
      storage_class = "STANDARD_IA"
    }

    transition {
      days          = 365
      storage_class = "GLACIER"
    }
  }
}
```

- [ ] **Step 4: Write `terraform/glue.tf`**

```hcl
resource "aws_glue_job" "identity_resolution" {
  name     = "${var.project_name}-identity-resolution"
  role_arn = aws_iam_role.glue.arn

  command {
    script_location = "s3://${aws_s3_bucket.data_lake.bucket}/scripts/identity_resolution.py"
    python_version  = "3.12"
  }

  default_arguments = {
    "--TempDir"        = "s3://${aws_s3_bucket.data_lake.bucket}/tmp/"
    "--job-bookmark-option" = "job-bookmark-enable"
  }
}
```

- [ ] **Step 5: Write `terraform/redshift.tf`**

```hcl
resource "aws_redshiftserverless_namespace" "analytics" {
  namespace_name = "${var.project_name}-${var.environment}"
  db_name        = "customer360"
  admin_username = "admin"
  admin_user_password = var.redshift_admin_password
}

resource "aws_redshiftserverless_workgroup" "analytics" {
  workgroup_name = "${var.project_name}-${var.environment}-wg"
  namespace_name = aws_redshiftserverless_namespace.analytics.namespace_name
  base_capacity  = 32
}
```

- [ ] **Step 6: Write `terraform/iam.tf`**

```hcl
resource "aws_iam_role" "glue" {
  name = "${var.project_name}-glue-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action = "sts:AssumeRole"
      Effect = "Allow"
      Principal = {
        Service = "glue.amazonaws.com"
      }
    }]
  })
}
```

- [ ] **Step 7: Write `terraform/kms.tf`**

```hcl
resource "aws_kms_key" "data_lake" {
  description             = "KMS key for Customer 360 data lake"
  deletion_window_in_days = 7
  enable_key_rotation     = true
}

resource "aws_kms_alias" "data_lake" {
  name          = "alias/${var.project_name}-${var.environment}"
  target_key_id = aws_kms_key.data_lake.key_id
}
```

- [ ] **Step 8: Write `terraform/outputs.tf`**

```hcl
output "data_lake_bucket" {
  value = aws_s3_bucket.data_lake.bucket
}

output "kms_key_arn" {
  value = aws_kms_key.data_lake.arn
}

output "redshift_workgroup_endpoint" {
  value = aws_redshiftserverless_workgroup.analytics.endpoint
}
```

- [ ] **Step 9: Validate Terraform syntax**

Run:
```bash
cd terraform
terraform fmt -check
terraform validate
```
Expected: `terraform fmt -check` passes and `terraform validate` reports "Success! The configuration is valid."

- [ ] **Step 10: Commit**

```bash
git add terraform/
git commit -m "feat: add Terraform infrastructure stubs"
```

---

## Task 12: Create CAR Data Quality Expectations

**Files:**
- Create: `data_quality/expectations/car_expectations.json`
- Create: `data_quality/expectations/car_schema_v1.json`

- [ ] **Step 1: Write expectation suite**

```json
{
  "expectation_suite_name": "car_daily_suite",
  "expectations": [
    {
      "expectation_type": "expect_column_values_to_not_be_null",
      "kwargs": {"column": "party_token"}
    },
    {
      "expectation_type": "expect_column_values_to_not_be_null",
      "kwargs": {"column": "snapshot_date"}
    },
    {
      "expectation_type": "expect_column_values_to_be_between",
      "kwargs": {"column": "data_quality_score", "min_value": 0.0, "max_value": 1.0}
    },
    {
      "expectation_type": "expect_column_values_to_be_of_type",
      "kwargs": {"column": "txn_count_30d", "type_": "int"}
    },
    {
      "expectation_type": "expect_column_values_to_not_be_null",
      "kwargs": {"column": "support_tickets_30d"}
    },
    {
      "expectation_type": "expect_column_values_to_not_be_null",
      "kwargs": {"column": "failed_login_30d"}
    },
    {
      "expectation_type": "expect_table_row_count_to_be_between",
      "kwargs": {"min_value": 1}
    }
  ]
}
```

- [ ] **Step 2: Write CAR schema contract**

Create `data_quality/expectations/car_schema_v1.json`:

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

- [ ] **Step 3: Validate JSON files**

Run:
```bash
python -c "import json; json.load(open('data_quality/expectations/car_expectations.json'))"
python -c "import json; json.load(open('data_quality/expectations/car_schema_v1.json'))"
```
Expected: No output (valid JSON)

- [ ] **Step 4: Commit**

```bash
git add data_quality/expectations/
git commit -m "feat: add CAR data quality expectation suite and schema contract"
```

---

## Task 13: Render ERD Diagrams

**Files:**
- Create: `docs/erd/customer_360_erd.md`
- Create: `docs/erd/car_erd.md`
- Create: `docs/erd/customer_360_erd.svg`
- Create: `docs/erd/car_erd.svg`

- [ ] **Step 1: Write Customer 360 ERD source**

```markdown
# Customer 360 ERD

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
```

- [ ] **Step 2: Write CAR ERD source**

```markdown
# CAR v1 ERD

```mermaid
erDiagram
    PARTY ||--|| CAR_DAILY : produces
    CAR_DAILY {
        string party_token
        date snapshot_date
        decimal avg_balance_30d
        int txn_count_30d
        int app_sessions_30d
        int support_tickets_30d
        boolean consent_ai_model
    }
```
```

- [ ] **Step 3: Render SVG diagrams**

Prerequisite: Node.js installed. Verify with `node --version`.

Install Mermaid CLI:

```bash
npm install -g @mermaid-js/mermaid-cli
```

Render:

```bash
mmdc -i docs/erd/customer_360_erd.md -o docs/erd/customer_360_erd.svg
mmdc -i docs/erd/car_erd.md -o docs/erd/car_erd.svg
```

Expected: Two `.svg` files created without errors.

Fallback: if `mmdc` is unavailable, the `.md` Mermaid sources remain valid deliverables and render natively in GitHub/GitLab.

- [ ] **Step 4: Commit**

```bash
git add docs/erd/
git commit -m "docs: add ERD diagram sources and rendered SVGs"
```

---

## Task 14: Consolidate Submission Document

**Files:**
- Create: `docs/submission/MAL_CUSTOMER_360_SUBMISSION.md`

- [ ] **Step 1: Write consolidated submission doc**

```markdown
# Mal Customer 360 & CAR Platform — Submission

## Candidate Submission

This package contains the architecture, schema design, sample code, and infrastructure stubs for Mal's foundational Customer 360 and Customer Analytics Record (CAR) platform.

## Where to Find Each Deliverable

| Requirement | Location |
|---|---|
| Architecture document | `docs/superpowers/specs/2026-06-22-customer-360-car-platform-design.md` |
| Customer 360 ERD | `docs/erd/customer_360_erd.md` and design spec Section 5 |
| CAR ERD | `docs/erd/car_erd.md` and design spec Section 7 |
| Identity resolution pseudocode | Design spec Section 4.5 |
| Identity resolution implementation | `src/identity_resolution/` with tests in `tests/identity_resolution/` |
| Customer 360 DDL | `sql/ddl/customer_360_schema.sql` |
| CAR DDL | `sql/ddl/car_schema.sql` |
| PII tier views | `sql/views/pii_tier_views.sql` |
| Infrastructure-as-code | `terraform/` |
| Data quality checks | `data_quality/expectations/car_expectations.json` |
| CAR schema contract | `data_quality/expectations/car_schema_v1.json` |

## How to Run Tests

```bash
python -m venv .venv
# On macOS/Linux:
source .venv/bin/activate
# On Windows:
# .venv\Scripts\activate
pip install -r requirements-dev.txt
pytest
```

## Key Design Decisions

1. **Lakehouse-first on AWS** for flexibility and ML readiness.
2. **Deterministic identity resolution for v1 launch** to de-risk Q2.
3. **Role-based PII tiers** (T0–T3) with masking and tokenization.
4. **Daily pseudonymized CAR snapshot** for the AI team.
5. **GDPR-aligned consent registry** with default-deny policy.

## Assumptions

- Source systems do not currently feed AWS.
- No universal customer ID exists across systems.
- Matching keys: national ID, email, phone, account number, device ID, name + DOB.
- Consent capture is inconsistent and must be centralized.
```

- [ ] **Step 2: Commit**

```bash
git add docs/submission/MAL_CUSTOMER_360_SUBMISSION.md
git commit -m "docs: add consolidated submission document"
```

---

## Task 15: Finalize README and Run Full Test Suite

**Files:**
- Modify: `README.md`

- [ ] **Step 1: Update `README.md` with test instructions**

Replace the skeleton with the full README including the test command and submission doc path.

- [ ] **Step 2: Install dependencies and run all tests**

Run:
```bash
python -m venv .venv
# On macOS/Linux:
source .venv/bin/activate
# On Windows:
# .venv\Scripts\activate
pip install -r requirements-dev.txt
pytest --cov=src --cov-report=term-missing
```
Expected: All tests PASS with coverage report.

- [ ] **Step 3: Run linting**

Run: `ruff check src tests`
Expected: PASS

- [ ] **Step 4: Commit**

```bash
git add README.md
git commit -m "docs: finalize README and validate full test suite"
```

---

## Completion Checklist

- [ ] All Python modules implemented with passing tests.
- [ ] SQL DDL scripts created for Customer 360, consent summary, CAR, and PII views.
- [ ] Terraform stubs created for S3, Glue, Redshift, IAM, and KMS.
- [ ] Data quality expectation suite created.
- [ ] ERD diagram sources created.
- [ ] Consolidated submission document created.
- [ ] README finalized with run instructions.
- [ ] Full test suite passes and linting is clean.
