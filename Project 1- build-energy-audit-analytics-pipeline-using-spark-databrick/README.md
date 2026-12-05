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

## 📚 **Key Terms & Abbreviations**

| **Term** | **Full form** | **Meaning in this project** |
|----------|---------------|-----------------------------|
| **ARO** | Asset Retirement Obligation | Estimated cost to plug wells and dismantle facilities at the end of their life, recorded as a liability |
| **DD&A** | Depreciation, Depletion & Amortization | Expense that spreads the cost of oil and gas properties and equipment over their productive life |
| **UOP** | Units-of-Production | DD&A method based on volumes produced relative to remaining reserves |
| **BOE** | Barrel of Oil Equivalent | Common volume unit for oil, gas and NGL (6 Mcf of gas = 1 BOE) |
| **BBL / MCF** | Barrel / Thousand Cubic Feet | Units for liquids / natural gas |
| **NGL** | Natural Gas Liquids | Liquids (ethane, propane, butane) separated from natural gas |
| **WI / NRI** | Working Interest / Net Revenue Interest | Company's share of well costs / share of well revenue after royalties |
| **JIB** | Joint Interest Billing | Billing partners for their share of costs on jointly owned wells |
| **WTI** | West Texas Intermediate | US crude oil benchmark price |
| **MTM** | Mark-to-Market | Fair value of an open derivative at the reporting date |
| **ETRM** | Energy Trading and Risk Management system | Client system that records hedges |
| **GL / TB** | General Ledger / Trial Balance | Full set of accounting entries / account balances by entity |
| **ERP** | Enterprise Resource Planning | Client accounting system (SAP S/4HANA) |
| **AP / PO / GR** | Accounts Payable / Purchase Order / Goods Receipt | Documents used in the three-way match |
| **BAI2** | Bank Administration Institute format v2 | Standard bank statement file format |
| **MUS** | Monetary Unit Sampling | Statistical sampling where every dollar has an equal chance of selection |
| **ASC** | Accounting Standards Codification (FASB) | US GAAP standards: **ASC 606** revenue, **ASC 932** extractive activities (oil & gas), **ASC 360** impairment of long-lived assets, **ASC 410-20** asset retirement obligations, **ASC 815** derivatives & hedging |
| **PCAOB AS 2401** | Public Company Accounting Oversight Board Auditing Standard 2401 | Auditor's responsibility to consider fraud, including journal entry testing |
| **ISA 240** | International Standard on Auditing 240 | International equivalent of AS 2401 |
| **ADLS Gen2** | Azure Data Lake Storage Generation 2 | Cloud storage for the client extracts |
| **CDF** | Change Data Feed | Delta Lake feature that exposes only changed rows to downstream layers |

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


### 🪜 **Process Steps by Layer**

**🥉 Bronze: Ingest and prove completeness**
1. Read the client's delivery manifest (who delivered each file, when, expected row count, control total and hash).
2. Profile every delivered file: compute its **SHA-256 hash**, **row count** and **control total**, and compare them with the manifest.
3. Write the results to a **file control log**, and send late or mismatched files to a **rejection log** for client resubmission (3 of 58 files flagged).
4. Stream monthly journal entry files in with **Autoloader** (`trigger(availableNow=True)`), so only new files are read on each run.
5. Batch-load the other sources with **all columns as strings**, so no raw value is lost to an early type cast.
6. Add lineage columns `_source_file` and `_ingested_at` to every row.

**🥈 Silver: Validate, standardize and reconcile**
1. Enforce types: money as `DECIMAL(18,2)`, dates parsed from mixed formats, percentages such as `87.5%` converted to decimals.
2. Standardize codes and units: upper-case entity, well and vendor codes, and convert volumes to **BBL, MCF and BOE** (MMCF × 1,000 → MCF).
3. Remove duplicates, such as journal lines re-delivered by the client.
4. Flag nulls, negatives and broken links (unknown vendors, wells with no property pool) and log each one, with its value and severity, to a single **exceptions table**.
5. **MERGE** (upsert) journal entries on `je_id + line_no`, with **Change Data Feed** enabled.
6. Run five **completeness reconciliations** before any testing:
   - the trial balance is in balance
   - journal entries roll forward from the opening to the closing trial balance
   - subledgers agree to GL control accounts
   - production agrees to sales volumes
   - revenue agrees to the GL

**🥇 Gold: Model, test and publish**
1. Build conformed **dimensions**: Entity, Account, Well/Field, Vendor, Purchaser, User and Date (with weekend and holiday flags).
2. Build **fact tables**: Journal Entries (loaded incrementally from the Change Data Feed), Revenue, Production, Payables, Fixed Assets, Derivatives and Cash.
3. Publish **data completeness status** per source and an incremental **monthly entity summary**.
4. Run the **audit analytics** and **sample selections** (below). Every test writes `is_exception` and `exception_amount`.
5. Write an **audit test summary**, export every result as a CSV workpaper, and serve the tables to **Power BI**.

---

## 🔍 **Audit Analytics**

| **Test**                         | **Standard**             | **What it does**                                                       |
|----------------------------------|--------------------------|-------------------------------------------------------------------------|
| **Journal Entry Testing**        | PCAOB AS 2401 / ISA 240  | Scores 100% of entries on 9 weighted fraud-risk criteria (see below) |
| **Revenue Recomputation**        | ASC 606                  | Volume × realized price − deductions vs booked revenue and benchmark prices |
| **DD&A Recomputation**           | ASC 932                  | Depreciation, Depletion & Amortization recomputed with the units-of-production method from production and the reserve report |
| **Impairment Indicators**        | ASC 360                  | Carrying value vs undiscounted future net cash flows                    |
| **ARO Roll-forward**             | ASC 410-20               | Asset Retirement Obligation accretion and closing liability recomputation (see below) |
| **Hedge Valuation**              | ASC 815                  | Swap and collar settlements and Mark-to-Market (MTM) fair values vs an independent forward curve |
| **Payables Tests**               | Cutoff / Fraud risk      | Three-way match (see below), unrecorded liabilities, duplicate payments, vendor bank changes |
| **Sample Selection**             | Audit sampling           | Risk-based, seeded random and Monetary Unit Sampling (MUS), fully reproducible (see below) |

---

## 🚩 **Journal Entry Fraud-Risk Criteria**

Every FY2026 journal entry (**5,737 entries, 100% of the population**) is scored against the fraud-risk criteria in **PCAOB AS 2401 / ISA 240**. Each criterion that applies adds its weight to the entry's **risk score**:

| **Criterion** | **Rule applied** | **Weight** |
|---------------|------------------|:----------:|
| Post-period-end entry | Recorded after 31 Dec 2026 but posted back into FY2026 | 3 |
| Manual entry to revenue | Manual entry that hits a revenue account | 3 |
| Senior management entry | Created by the CFO, CEO or VP Finance (from the ERP user listing) | 3 |
| Unbalanced entry | Total debits ≠ total credits | 3 |
| Suspicious description | Description contains *"plug"*, *"topside"*, *"per CFO"* or *"management adj"* | 2 |
| Weekend posting | Manual entry posted on a Saturday or Sunday | 2 |
| Holiday posting | Manual entry posted on a US public holiday | 2 |
| No approver | Manual entry with no approver recorded | 2 |
| Round amount | Largest line is ≥ $10,000 and an exact multiple of $10,000 | 1 |

**Risk bands:** **HIGH** = score ≥ 5 · **MEDIUM** = 3–4 · **LOW** = 1–2 · **NONE** = 0. HIGH entries are reported as exceptions for follow-up (**50** in this run).

**How the criteria were chosen:**
- They follow the fraud-risk characteristics listed in AS 2401 / ISA 240, such as entries made at unusual times, by unexpected users, to rarely used or sensitive accounts (revenue), close to or after period end, with round numbers, or with little or no explanation.
- Weekend, holiday and approver checks apply only to **manual** entries, because system interfaces post month-end accruals on any calendar day and would create noise.
- Higher weights (3) go to criteria most closely linked to management override of controls. Lower weights go to criteria that are common in normal activity (round amounts).
- Weights and thresholds are parameters the engagement team owns and can tune for each engagement.
- The test asserts that the number of scored entries equals the full population, which proves 100% coverage.

---

## 🧾 **Three-Way Match**

A three-way match checks that the company only pays for what it **ordered** and **received**. Each vendor invoice is compared with its **purchase order (PO)** and **goods receipt (GR)**, using a **2% tolerance**:

| **Result** | **Meaning** |
|------------|-------------|
| ✅ **MATCHED** | Invoice agrees to the PO and the goods receipt |
| ❌ **INVOICE_EXCEEDS_RECEIPT** | Invoice amount is more than 2% above the value actually received (possible over-billing) |
| ❌ **INVOICE_EXCEEDS_PO** | Invoice amount is more than 2% above the approved PO |
| ❌ **NO_GOODS_RECEIPT** | A PO exists but nothing was recorded as received |
| ℹ️ **NON_PO_INVOICE** | Invoice with no PO; listed for review but not an exception |

In this run, **25 invoices** were billed above the value received.

---

## 🛢️ **ARO Accretion & Closing Liability Recomputation**

An **Asset Retirement Obligation (ASC 410-20)** is recorded at the present value of the future cost to plug wells and decommission facilities. Because it is discounted, the liability grows over time as the settlement date gets closer. That yearly increase is **accretion expense**, the "interest" on the obligation.

For each of the **53 obligations** (50 wells and 3 facilities) the pipeline recomputes:

```text
Accretion (recomputed)   = Opening liability × Credit-adjusted risk-free rate

Closing liability        = Opening liability
(recomputed)               + Liabilities incurred (new wells)
                           + Revisions in estimates
                           − Liabilities settled (wells plugged)
                           + Accretion (recomputed)
```

Both results are compared with the client's ARO schedule. Any difference above **$1,000** in either accretion or the closing liability is an exception (**3** found). The closing liability is also reconciled to the **GL ARO account (2500)** by entity.

---

## 🎯 **Sample Selection (Risk-Based, Seeded Random & MUS)**

Samples are generated in Spark with a **fixed seed (`20261231`)** that is stored with every selected item, so a reviewer can re-perform the exact same selection.

| **Method** | **Population** | **How items are selected** | **Items** |
|------------|----------------|----------------------------|:---------:|
| **Risk-based** | Journal entries | Every entry with a **HIGH** risk score is selected, so there is no sampling risk on the riskiest items | 50 |
| **Seeded random** | Remaining (non-HIGH) journal entries | Each entry gets a key `SHA-256(je_id + seed)`. Entries are sorted by that key and the first **25** are taken | 25 |
| **Monetary Unit Sampling (MUS)** | AP invoices posted by 31 Dec 2026 | Sampling interval = total invoice value ÷ **40**. A random start between 0 and the interval is drawn from the seed. Invoices are lined up by invoice ID with a running total, and every invoice that contains a sampling point (start, start + interval, start + 2×interval, …) is selected | 40 |

**Why it is fully reproducible:**
- Spark's built-in `DataFrame.sample()` can return different rows depending on cluster size and data partitioning. Ranking by a **hash of the item ID and the seed** gives the same order everywhere, so the same seed always returns the same sample.
- MUS uses a deterministic order (invoice ID) and a seeded random start, so the sampling points never change.
- MUS weights selection by dollar value: larger invoices are more likely to be picked, and any invoice larger than the sampling interval is always selected.
- The notebook selects the sample **twice with the same seed and asserts the two results are identical**, which is the re-performance evidence the audit file needs.
- Changing the seed produces a new, equally reproducible sample.

---

## 📊 **Power BI Reporting Layer**

Power BI connects to the **Gold layer** tables via **Databricks SQL Warehouse** for visual insights.

![img.png](resources/coppervein_audit_analytics_report.jpg)

*Dashboard preview rendered in Python from the Gold-layer tables. It shows the same visuals and numbers as the key insights below and is a mock-up of the Power BI report, not a screenshot of it.*

### 💡 **Key Insights from the Dashboard**

**📒 Journal entry risk**
- All **5,737** FY2026 journal entries were scored. **50 (0.9%)** are HIGH risk, 30 MEDIUM and 130 LOW.
- HIGH-risk entries sit mainly in the operating entities: **Permian Upstream (14)**, **Midstream (13)** and **Anadarko Upstream (13)**, then Chemicals (9) and Holdings (1).
- **Every entry made by senior management scored HIGH**: the CFO's 16 entries, the CEO's 8 and the VP Finance's 8. This is the strongest signal of possible management override and the first area for fieldwork.

**💰 Revenue**
- Booked upstream revenue was **$136.92M** against **$136.60M** recomputed from volumes, prices and deductions. That is a net overstatement of **$313K (0.23%)**, concentrated in **oil** (Anadarko $219K, Permian $94K).
- **12 well-months** failed the revenue recomputation and **6** had sales volumes that did not agree with production. All realized prices were within the expected range of the WTI and Henry Hub benchmarks.
- Monthly revenue fell from **$14.0M in January to $8.8M in October** before recovering to $10.4M in December. That trend helps set expectations for analytical procedures.
- **21 revenue-to-GL breaks** trace back to the same manual top-side revenue entries flagged by journal entry testing.

**🛢️ DD&A, reserves and impairment**
- The **Red Mesa** pool's DD&A is booked **8.8% below** the units-of-production recomputation (about **$1.2M** understated). Every other pool is within ±0.7%.
- **Sandhill** shows an **impairment indicator**: its carrying value of **$112.5M** exceeds its undiscounted future net cash flows of **$51.1M**, so an ASC 360 impairment test is needed.

**📑 Payables**
- **59 invoices ($5.29M)** were for services received in 2026 but recorded in 2027. These are potential **unrecorded liabilities**, led by Permian Upstream (28 invoices, $2.94M) and Anadarko Upstream (19 invoices, $1.51M).
- **25 invoices** were billed above the value received ($272K over-billed), and **6 duplicate payments** ($112K) were made on re-keyed invoice numbers.
- **5 vendors** had their bank accounts changed within 30 days before payments totalling **$3.1M**, two of them changed by the CFO. Two vendor records share a tax ID and bank account.

**📈 Hedges and ARO**
- **18 derivative positions** differ from independent values, and all of them come from just **two trades** (16 open months and 2 settlements). That pattern points to a stale or wrong forward curve in the client's system rather than random errors.
- **3 of 53** asset retirement obligations have accretion errors.

**✅ Data completeness**
- **55 of 58** files were accepted. One production file was short by a row, the AP invoice file's control total was $18,500 off, and the bank confirmations arrived a week late.
- Reconciliations found a **$48,250** bank reconciling item (Midstream), a **$3,400** JIB subledger gap (Anadarko), and a **$12,500** gap where the trial balance does not roll forward (Midstream).

---

## ✅ **Outcomes**

- ⏱️ Automated monthly, interim and year-end ingestion using Autoloader
- 🧾 File-level completeness evidence with hashes, row counts and control totals
- 🔗 Automated reconciliations replace weeks of manual tie-outs
- 🔎 100% population testing of **5,737** journal entries (50 high-risk entries flagged)
- 🧮 Recomputed revenue, DD&A (Depreciation, Depletion & Amortization), ARO (Asset Retirement Obligation) and hedge values against independent drivers
- 🎯 Reproducible sample selections issued at interim
- 🧩 Unified and governed schemas with full lineage via Unity Catalog
- 🚀 Reusable pipeline that rolls forward to FY2027 and other energy clients

---

*Coppervein Energy Holdings is a fictional company. All names and data in this project are synthetic and for demonstration purposes only.*
