markdown
# POE2 Currency Market Data Pipeline 

An end-to-end automated data engineering pipeline that ingests 
real-time Path of Exile 2 currency market data and processes it 
through a medallion architecture on Databricks.

## Architecture

poe.ninja API
↓
Bronze Layer → Raw currency data (50+ currencies)
↓
Silver Layer → Cleaned, validated, categorized data
↓
Gold Layer → Market insights & business analytics


## Tech Stack

| Tool | Purpose |
|------|---------|
| Apache PySpark | Distributed data processing |
| Databricks | Cloud compute platform |
| Delta Lake | ACID-compliant data storage |
| Python Requests | REST API ingestion |
| poe.ninja API | Real-time POE2 market data |

## Pipeline Steps

### 1. Extract (Bronze Layer)
- Fetches live currency exchange data from poe.ninja API
- Ingests 50+ currencies from Runes of Aldur league
- Stores raw data as Delta Lake table with no transformations

### 2. Transform (Silver Layer)
- Filters invalid records (zero prices, zero volume)
- Rounds values to 4 decimal places
- Categorizes currencies by volume:
  - High: volume > 10,000
  - Medium: volume > 1,000
  - Low: volume < 1,000
- Categorizes currencies by value:
  - Expensive: price > 1
  - Moderate: price > 0.1
  - Cheap: price < 0.1

### 3. Load (Gold Layer)
Three business-ready tables:
- **poe2_gold_top_traded** — Top 10 most traded currencies
- **poe2_gold_volume_summary** — Volume analytics by category
- **poe2_gold_expensive** — Most expensive currencies ranked

## Project Structure

poe2-data-pipeline/
├── pipeline.py # Main pipeline code
├── requirements.txt # Python dependencies
└── README.md # Project documentation


## How to Run

### Prerequisites
- Databricks Community Edition account
- Python 3.12+
- PySpark

### Setup
1. Clone this repository
```bash
git clone https://github.com/yourusername/poe2-data-pipeline.git
```

2. Create a Databricks cluster

3. Import `pipeline.py` into a Databricks notebook

4. Run the notebook — pipeline completes in under 60 seconds

## Sample Output

### Top 5 Most Traded Currencies
| Currency | Price | Volume |
|----------|-------|--------|
| chaos | 0.1138 | 35554.0 |
| exalted | 0.0025 | 4419.0 |
| divine | 1.0 | 3200.0 |
| vaal-armourers-infuser | 1.11 | 856.0 |
| orb-of-extraction | 0.6044 | 32.33 |

## Key Achievements
- Ingests 50+ real-time currency prices via REST API
- Processes data through 3-layer medallion architecture
- Stores all layers as ACID-compliant Delta Lake tables
- Pipeline completes end-to-end in under 60 seconds
- Zero data loss guaranteed via Delta Lake transactions

## Resume Description
> Built an end-to-end automated data pipeline on Databricks 
> ingesting real-time Path of Exile 2 currency market data from 
> poe.ninja API, processing 50+ currencies through medallion 
> architecture (Bronze → Silver → Gold) using PySpark and Delta 
> Lake, generating market insights including top traded currencies 
> and price categorization.

## Project 2: POE2 Divine Profit Pipeline

Analyzes 277+ POE2 currencies across Currency, Fragments, 
Essences and Runes to identify best profit opportunities 
relative to Divine Orbs.

### Features
- Fetches 277+ currencies across 4 types
- Calculates profit margins relative to divine orb
- Categorizes trades as HOT, GOOD, OK
- Identifies best volume and liquidity opportunities
- Full medallion architecture — Bronze, Silver, Gold
  
## Connect
- LinkedIn: linkedin.com/in/nishant-pimple
- Email: jiten.nish@gmail.com
