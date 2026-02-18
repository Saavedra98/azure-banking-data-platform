# Data Dictionary

This document describes the structure of the datasets used in the Azure Banking Data Platform project.

The platform follows a Medallion Architecture (RAW → CURATED → ANALYTICS) and includes both operational and analytical tables.

---

# Customers

## Source / Curated Layer

| Column Name   | Data Type  | Description |
|--------------|-----------|-------------|
| customer_id  | int       | Unique identifier of the customer (business key). |
| first_name   | string    | Customer first name. |
| last_name    | string    | Customer last name. |
| age          | int       | Customer age. |
| city         | string    | City of residence. |
| segment      | string    | Customer segmentation category (Retail, Premium, Corporate). |

---

## DimCustomer (Analytics - SCD Type 2)

| Column Name    | Data Type | Description |
|---------------|----------|-------------|
| customer_sk   | long     | Surrogate key generated in analytics layer. |
| customer_id   | int      | Business key from source system. |
| first_name    | string   | Customer first name. |
| last_name     | string   | Customer last name. |
| age           | int      | Customer age. |
| city          | string   | City of residence. |
| segment       | string   | Customer segmentation category. |
| effective_from| date     | Start date of record validity. |
| effective_to  | date     | End date of record validity. |
| is_current    | boolean  | Flag indicating active record version. |

---

# Accounts

| Column Name  | Data Type | Description |
|-------------|----------|-------------|
| account_id  | int      | Unique account identifier. |
| customer_id | int      | Foreign key referencing Customers. |
| product_id  | int      | Foreign key referencing Products. |
| open_date   | date     | Date when account was opened. |

---

# Products

| Column Name   | Data Type | Description |
|--------------|----------|-------------|
| product_id   | int      | Unique product identifier. |
| product_name | string   | Name of financial product. |
| currency     | string   | Currency of the product (USD, EUR, PEN). |

---

# Channels

| Column Name  | Data Type | Description |
|-------------|----------|-------------|
| channel_id  | int      | Unique channel identifier. |
| channel_name| string   | Channel name (Web, Mobile, ATM, Branch). |

---

# Transactions (FactTransactions - Analytics Layer)

| Column Name   | Data Type | Description |
|--------------|----------|-------------|
| txn_id       | long     | Unique transaction identifier. |
| account_id   | int      | Foreign key referencing Accounts. |
| customer_sk  | long     | Surrogate key referencing DimCustomer. |
| channel_id   | int      | Foreign key referencing Channels. |
| txn_type     | string   | Type of transaction (Debit or Credit). |
| amount       | double   | Transaction amount. |
| txn_ts       | timestamp| Transaction timestamp. |
| txn_date     | date     | Derived transaction date. |
| date_key     | int      | Date surrogate key (yyyyMMdd). |
| load_date    | date     | Data load date (partition column). |

---

# Exchange Rate

| Column Name   | Data Type | Description |
|--------------|----------|-------------|
| date         | date     | Exchange rate date. |
| from_currency| string   | Base currency. |
| to_currency  | string   | Target currency. |
| rate         | double   | Exchange conversion rate. |

---

# Technical Notes

- RAW layer is partitioned by year/month/day.
- CURATED layer uses Delta Lake for ACID compliance.
- Transactions are processed incrementally using Delta MERGE.
- DimCustomer implements Slowly Changing Dimension Type 2.
- Analytics layer follows a star schema design.
