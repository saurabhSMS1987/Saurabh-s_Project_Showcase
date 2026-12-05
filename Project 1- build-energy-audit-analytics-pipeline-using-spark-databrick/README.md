# ⚡ **Build Energy Audit Analytics Pipeline using Spark & Databricks**

## 📖 **Project Overview**

Coppervein Energy Holdings (a fictional client) is a mid-cap energy company with upstream oil and gas production in the Permian and Anadarko basins, a gathering and processing (midstream) business, and a specialty chemicals plant. Its FY2026 integrated audit relied on spreadsheets pulled by hand from many client systems, including the ERP general ledger, production accounting, joint interest billing, fixed asset and reserve registers, hedge records and bank statements. This led to **weeks of manual tie-outs**, **late sample selections**, **limited journal entry coverage**, and **little visibility into unusual activity** until fieldwork was nearly over.

The project builds a **Centralized Audit Data Lakehouse** using **Azure Databricks**, **ADLS Gen2**, and **Unity Catalog**, adopting the **Bronze → Silver → Gold** data architecture. It gives the engagement team one reconciled, read-only copy of the client's data, and runs audit analytics on **100% of the population** instead of samples.

> All data in this project is **synthetic**, generated from a fixed seed, with planted data quality issues and audit findings for the pipeline to detect.

---

## 🎯 **Objectives**

- Automate ingestion of client extracts (general ledger, production, revenue, hedges, payables, bank and more) at interim and year end
- Prove completeness with file-level **hashes, row counts and control totals** before any testing
- Validate, standardize and reconcile data (TB roll-forward, subledgers to GL, production to revenue)
- Test **100% of journal entries** and recompute revenue, DD&A, ARO and hedge values
- Generate **reproducible sample selections** with fixed seeds
- Deliver **Power BI** dashboards that point fieldwork at the highest-risk accounts, entities and periods

---

## 🧰 **Tools & Technologies**

| **Layer**       | **Tool / Service**                | **Purpose**                                      |
|-----------------|-----------------------------------|-------------------------------------------------|
| **Ingestion**   | Databricks Autoloader (Structured Streaming) | Incremental loading of client extracts from ADLS |
| **Storage**     | Azure Data Lake Storage (ADLS Gen2) | Centralized, read-only store of client extracts  |
| **Processing**  | Azure Databricks (PySpark, Delta Lake) | Validation, reconciliation and transformation   |
| **Governance**  | Unity Catalog                | Engagement-level access control and lineage      |
| **Analytics**   | PySpark / Spark SQL          | Journal entry testing, recomputations, sampling  |
| **Visualization** | Power BI                      | Audit risk and completeness dashboards           |

---

## 🧱 **Data Architecture**
![img.png](resources/project_architecture.png)

## 🗂 **Folder Structure** (ADLS Container: `coppervein-fy26-extracts`)

The folder structure within the **ADLS container** is organized by source (table).
**Journal entries** have a **`landing/`** subfolder for incoming monthly files, and the **roll-forward** period arrives in an **`incoming/`** folder.

```plaintext
coppervein-fy26-extracts/
│
├── master-data/
│   ├── entities/              # Legal entities and segments
│   ├── chart_of_accounts/     # GL accounts and financial statement captions
│   ├── wells/                 # Wells, fields, basins, working & net revenue interests
│   ├── vendors/               # Vendor master (bank accounts, change history)
│   ├── purchasers/            # Oil, gas, NGL and chemical customers
│   ├── gl_users/              # ERP users (senior management flags)
│   └── calendar/              # Date dimension with US holidays
│
├── fy2026-extracts/
│   ├── journal_entries/
│   │   └── landing/           # ← Monthly GL journal entry files
│   ├── trial_balance/         # Opening and closing trial balance by entity
│   ├── production/            # Oil, gas and NGL volumes by well and month
│   ├── revenue/               # Sales volumes, realized prices, deductions
│   ├── jib/                   # Joint interest billing to partners
│   ├── fixed_assets/          # Property pools, additions, DD&A
│   ├── reserves/              # Third-party reserve report
│   ├── aro/                   # Asset retirement obligation schedule
│   ├── derivatives/           # Swaps and collars, settlements, MTM
│   ├── ap_purchase_orders/    # Purchase orders
│   ├── ap_goods_receipts/     # Goods receipts
│   ├── ap_invoices/           # Vendor invoices
│   ├── ap_payments/           # Payments
│   ├── inventory/             # Chemical plant inventory count
│   ├── bank_transactions/     # Bank statement transactions (BAI2)
│   ├── bank_confirmations/    # Year-end bank confirmations
│   ├── market_prices/         # Daily WTI and Henry Hub prices
│   └── forward_curves/        # Independent forward curves
│
├── roll-forward/
│   └── journal_entries/
│       └── incoming/          # ← January 2027 roll-forward entries
│
├── _control/                  # ← Delivery manifest: row counts, control totals, hashes
│
└── checkpoint/                # ← Used by Databricks Autoloader for streaming
```

---

### 📌 **Data Frequency**

- **journal_entries**, **production**, **revenue**, **jib**, **derivatives** → Monthly data ingestion
- **trial_balance**, **fixed_assets**, **ap_*** → Interim (Sep 30) and year-end (Dec 31) ingestion
- **reserves**, **aro**, **inventory**, **bank_confirmations** → Year-end ingestion
- **market_prices** → Daily data ingestion

---

## ⚙️ **ETL Workflow Overview**

| **Layer**   | **Description**                                                                 |
|-------------|---------------------------------------------------------------------------------|
| **Bronze**  | Raw ingestion using **Autoloader** into Delta tables, kept exactly as delivered. A **file control log** records the hash, row count and control total of every file, and flags late or mismatched files for resubmission. |
| **Silver**  | Schema-validated, standardized data (units in **BBL, MCF, BOE**; money as `DECIMAL`). Duplicates, nulls and broken links are logged to an **exceptions table**. **Completeness reconciliations** run before any testing. |
| **Gold**    | Integrated fact and dimension tables (Journal Entries, Revenue, Production, Payables, Fixed Assets, Derivatives, Cash) and **audit test results** for **Power BI** consumption. |

---

## 🔍 **Audit Analytics**

| **Test**                         | **Standard**             | **What it does**                                                       |
|----------------------------------|--------------------------|-------------------------------------------------------------------------|
| **Journal Entry Testing**        | PCAOB AS 2401 / ISA 240  | Scores 100% of entries on fraud-risk criteria (weekend, holiday, manual revenue, senior management, round amounts, post year end) |
| **Revenue Recomputation**        | ASC 606                  | Volume × realized price − deductions vs booked revenue and benchmark prices |
| **DD&A Recomputation**           | ASC 932                  | Units-of-production DD&A from production and the reserve report        |
| **Impairment Indicators**        | ASC 360                  | Carrying value vs undiscounted future net cash flows                    |
| **ARO Roll-forward**             | ASC 410-20               | Accretion and closing liability recomputation                           |
| **Hedge Valuation**              | ASC 815                  | Settlements and fair values vs an independent forward curve             |
| **Payables Tests**               | Cutoff / Fraud risk      | Three-way match, unrecorded liabilities, duplicate payments, vendor bank changes |
| **Sample Selection**             | Audit sampling           | Risk-based, seeded random and monetary unit samples, fully reproducible |

---

## 📊 **Power BI Reporting Layer**

Power BI connects to the **Gold layer** tables via **Databricks SQL Warehouse** for visual insights.

![img.png](resources/coppervein_audit_analytics_report.jpg)
---

## ✅ **Outcomes**

- ⏱️ Automated monthly, interim and year-end ingestion using Autoloader
- 🧾 File-level completeness evidence with hashes, row counts and control totals
- 🔗 Automated reconciliations replace weeks of manual tie-outs
- 🔎 100% population testing of **5,737** journal entries (50 high-risk entries flagged)
- 🧮 Recomputed revenue, DD&A, ARO and hedge values against independent drivers
- 🎯 Reproducible sample selections issued at interim
- 🧩 Unified and governed schemas with full lineage via Unity Catalog
- 🚀 Reusable pipeline that rolls forward to FY2027 and other energy clients

---

*Coppervein Energy Holdings is a fictional company. All names and data in this project are synthetic and for demonstration purposes only.*
