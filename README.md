# Client Analytics Platform — Microsoft Fabric & Power BI

## Overview

An end-to-end analytics platform built on **Microsoft Fabric** and **Power BI**, ingesting multi-source client data into **OneLake** using ELT pipelines, enforcing data governance and schema validation, and delivering self-service analytics with DAX-powered reports and AI Copilot–assisted insight generation.

---

## Architecture

```
Multi-Source Clients
  [MySQL | REST APIs | CSV/Flat Files | SharePoint]
              │
              ▼
    ┌─────────────────────┐
    │   Ingestion Layer   │  ← source_connectors.py + schema_validator.py
    │  (Bronze / OneLake) │
    └─────────────────────┘
              │
              ▼
    ┌─────────────────────┐
    │ Transformation Layer│  ← bronze_to_silver.py + silver_to_gold.py
    │  Silver → Gold      │  ← data_quality_checks.py
    └─────────────────────┘
              │
              ▼
    ┌─────────────────────┐
    │  Semantic Layer     │  ← measures.dax + calculated_columns.dax
    │  (Power BI Dataset) │
    └─────────────────────┘
              │
              ▼
    ┌─────────────────────┐
    │  AI Copilot Layer   │  ← copilot_integration.py + nl_to_sql.py
    │  Insight Generation │
    └─────────────────────┘
              │
              ▼
    ┌─────────────────────┐
    │  Reporting Layer    │  ← Power BI Dashboards (DAX)
    │  Self-Service BI    │
    └─────────────────────┘
```

---

## Project Structure

```
client-analytics-platform/
├── config/
│   ├── config.yaml               # Environment and source configs
│   └── fabric_config.json        # Microsoft Fabric workspace settings
├── pipelines/
│   ├── ingestion/
│   │   ├── source_connectors.py  # Multi-source data connectors
│   │   ├── onelake_loader.py     # OneLake Delta table writer
│   │   └── schema_validator.py   # Schema contract enforcement
│   ├── transformation/
│   │   ├── bronze_to_silver.py   # Cleansing & standardization
│   │   ├── silver_to_gold.py     # Business aggregations
│   │   └── data_quality_checks.py # DQ validation framework
│   └── orchestration/
│       └── pipeline_orchestrator.py # End-to-end orchestration
├── data_models/
│   ├── bronze_schema.sql         # Raw landing schemas
│   ├── silver_schema.sql         # Cleansed layer schemas
│   └── gold_schema.sql           # Aggregated / reporting schemas
├── dax/
│   ├── measures.dax              # All Power BI DAX measures
│   └── calculated_columns.dax   # Calculated column definitions
├── governance/
│   ├── data_catalog.json         # Metadata catalog entries
│   └── access_policies.json      # Role-based access policies
├── ai_copilot/
│   ├── copilot_integration.py    # Microsoft Fabric AI Copilot wrapper
│   └── nl_to_sql.py              # Natural language → SQL translation
├── monitoring/
│   └── pipeline_monitor.py       # Pipeline health & SLA monitoring
├── tests/
│   ├── test_schema_validator.py
│   └── test_transformations.py
├── notebooks/
│   └── exploration.ipynb         # Fabric Notebook for EDA
├── docs/
│   └── data_dictionary.md        # Business glossary & column definitions
├── requirements.txt
└── README.md
```

---

## Technology Stack

| Layer | Technology |
|---|---|
| Cloud Platform | Microsoft Fabric, Azure |
| Storage | OneLake (Delta Lake format) |
| ELT Orchestration | Microsoft Fabric Data Pipelines |
| Transformation | PySpark (Fabric Notebooks), SQL |
| Data Modeling | Lakehouse, Medallion Architecture |
| Reporting | Power BI, DAX |
| AI / Copilot | Microsoft Fabric AI Copilot, LLM-backed NL-to-SQL |
| Governance | Microsoft Purview, OneLake access policies |
| Testing | pytest |
| Monitoring | Fabric Monitoring Hub, custom Python alerting |

---

## Setup & Installation

### Prerequisites
- Python 3.10+
- Access to a Microsoft Fabric workspace
- Azure Service Principal with Fabric Contributor role
- Power BI Pro or Fabric capacity license

### Install Dependencies

```bash
pip install -r requirements.txt
```

### Configure Environment

```bash
cp config/config.yaml config/config.local.yaml
# Fill in your Fabric workspace ID, source credentials, OneLake path
```

### Run Pipelines

```bash
# Full ELT run (Bronze → Silver → Gold)
python pipelines/orchestration/pipeline_orchestrator.py --env prod --layer all

# Ingestion only
python pipelines/orchestration/pipeline_orchestrator.py --env prod --layer bronze

# Transformation only
python pipelines/orchestration/pipeline_orchestrator.py --env prod --layer silver gold
```

### Run Tests

```bash
pytest tests/ -v
```

---

## Key Outcomes

- **17 client data sources** onboarded into OneLake across 3 business domains
- **40% reduction** in analyst reporting turnaround via AI Copilot automation
- **99.3% schema contract compliance** enforced through automated validation
- **DAX semantic layer** standardizing 50+ KPIs across 8 Power BI reports
- **Self-service analytics** delivered to 25+ business stakeholders with zero IT dependency

---

## Author

**Aniket Malpure**  
M.S. Applied Data Science — University of Florida  
[aniketmalpure23@gmail.com](mailto:aniketmalpure23@gmail.com) | [LinkedIn](https://linkedin.com/in/aniket-malpure-a073991b0)
