# Azure Banking Data Platform Architecture

This project implements a modern Medallion Architecture in Azure using Delta Lake and cloud-native orchestration.

## Architecture Layers

### 1. RAW (Bronze)
- Ingested CSV files partitioned by year/month/day
- Stored in Azure Data Lake Gen2
- Immutable historical storage

### 2. CURATED (Silver)
- Delta Lake tables
- Schema enforcement
- Data cleaning and type casting
- Incremental processing enabled

### 3. ANALYTICS (Gold)
- Dimensional model
- SCD Type 2 implementation for DimCustomer
- FactTransactions optimized for BI consumption

## Orchestration
Azure Data Factory orchestrates the entire workflow using:
- Databricks Notebook activities
- Parameterized pipeline execution
- Dependency management

## Security
- Azure Key Vault for secret management
- Service Principal authentication (Client Credentials flow)
- Secure access to ADLS Gen2

## Processing Engine
Azure Databricks with Delta Lake:
- Incremental MERGE
- ACID transactions
- Time travel capabilities
