# Azure Banking Data Platform (Medallion Architecture)

End-to-end Azure Data Engineering project implementing a Medallion Architecture using:

- Azure Data Lake Gen2
- Azure Databricks (Delta Lake)
- Azure Data Factory
- SCD Type 2 implementation
- Incremental MERGE processing

---

## Architecture

RAW → CURATED → ANALYTICS

- RAW: Partitioned by year/month/day
- CURATED: Delta tables with cleaning and schema enforcement
- ANALYTICS:
  - DimCustomer (SCD Type 2)
  - DimAccount
  - DimProduct
  - DimChannel
  - DimDate
  - FactTransactions

---

## Key Features

- Incremental data processing
- Delta Lake MERGE (Upsert)
- Slowly Changing Dimension Type 2
- Orchestration with Azure Data Factory
- Parameterized pipelines
- Production-ready architecture

---

## Technologies Used

- PySpark
- Delta Lake
- Azure Data Factory
- Azure Databricks
- Azure Data Lake Storage Gen2

---

## Pipeline Flow

1. Raw → Curated
2. Incremental Merge (Transactions)
3. Analytics Layer (SCD2 + Fact)
4. Automated via ADF

---

## Author

Cristhian Saavedra  
Azure Data Engineer | Data Platform | Cloud Data
