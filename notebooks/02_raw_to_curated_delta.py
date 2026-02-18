# Databricks notebook source
dbutils.widgets.text("load_date", "")
load_date = dbutils.widgets.get("load_date") or "2026-02-17"


# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import types as T

# ---------- AUTH (tu enfoque) ----------
client_id = dbutils.secrets.get(scope='banking-secret-scope', key='client-id')
tenant_id = dbutils.secrets.get(scope='banking-secret-scope', key='tenant-id')
client_secret = dbutils.secrets.get(scope='banking-secret-scope', key='client-secret')

spark.conf.set("fs.azure.account.auth.type.standeanbankdatalake.dfs.core.windows.net", "OAuth")
spark.conf.set("fs.azure.account.oauth.provider.type.standeanbankdatalake.dfs.core.windows.net",
               "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
spark.conf.set("fs.azure.account.oauth2.client.id.standeanbankdatalake.dfs.core.windows.net", client_id)
spark.conf.set("fs.azure.account.oauth2.client.secret.standeanbankdatalake.dfs.core.windows.net", client_secret)
spark.conf.set("fs.azure.account.oauth2.client.endpoint.standeanbankdatalake.dfs.core.windows.net",
               f"https://login.microsoftonline.com/{tenant_id}/oauth2/token")

# ---------- PATHS ----------
storage = "standeanbankdatalake"
raw = f"abfss://raw@{storage}.dfs.core.windows.net/banking"
curated = f"abfss://curated@{storage}.dfs.core.windows.net/banking"

# Parámetro de carga (para ADF luego)
# Por ahora lo seteamos manual:
#load_date = "2026-02-17"  # luego lo cambias a 2026-02-18 para incremental

y, m, d = load_date.split("-")

def raw_path(entity: str) -> str:
    return f"{raw}/{entity}/year={y}/month={m}/day={d}"

def add_audit_cols(df, entity: str):
    return (df
        .withColumn("load_date", F.lit(load_date).cast("date"))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_entity", F.lit(entity))
        .withColumn("source_path", F.lit(raw_path(entity)))
    )

# ---------- READ HELPERS ----------
def read_csv(entity: str):
    return (spark.read
            .option("header", True)
            .option("inferSchema", False)  # enterprise: tipamos nosotros
            .csv(raw_path(entity)))

# ---------- CURATED: CHANNELS ----------
channels = read_csv("channels") \
    .select(
        F.col("channel_id").cast("int").alias("channel_id"),
        F.col("channel_name").cast("string").alias("channel_name")
    )
channels = add_audit_cols(channels, "channels")

# ---------- CURATED: PRODUCTS ----------
products = read_csv("products") \
    .select(
        F.col("product_id").cast("int").alias("product_id"),
        F.col("product_name").cast("string").alias("product_name"),
        F.col("currency").cast("string").alias("currency")
    )
products = add_audit_cols(products, "products")

# ---------- CURATED: CUSTOMERS ----------
customers = read_csv("customers") \
    .select(
        F.col("customer_id").cast("int").alias("customer_id"),
        F.col("first_name").cast("string").alias("first_name"),
        F.col("last_name").cast("string").alias("last_name"),
        F.col("age").cast("int").alias("age"),
        F.col("city").cast("string").alias("city"),
        F.col("segment").cast("string").alias("segment")
    )

# Reglas básicas de calidad (ejemplos):
customers = customers.withColumn("is_city_null", F.col("city").isNull().cast("int"))
customers = add_audit_cols(customers, "customers")

# ---------- CURATED: ACCOUNTS ----------
accounts = read_csv("accounts") \
    .select(
        F.col("account_id").cast("int").alias("account_id"),
        F.col("customer_id").cast("int").alias("customer_id"),
        F.col("product_id").cast("int").alias("product_id"),
        F.to_date("open_date", "yyyy-MM-dd").alias("open_date"),
        F.col("opening_balance").cast("double").alias("opening_balance")
    )
accounts = add_audit_cols(accounts, "accounts")

# ---------- CURATED: LOANS ----------
loans = read_csv("loans") \
    .select(
        F.col("loan_id").cast("int").alias("loan_id"),
        F.col("customer_id").cast("int").alias("customer_id"),
        F.col("loan_amount").cast("double").alias("loan_amount"),
        F.col("annual_rate").cast("double").alias("annual_rate"),
        F.col("term_months").cast("int").alias("term_months"),
        F.to_date("grant_date", "yyyy-MM-dd").alias("grant_date"),
        F.col("status").cast("string").alias("status")
    )
loans = add_audit_cols(loans, "loans")

# ---------- CURATED: LOAN PAYMENTS ----------
loan_payments = read_csv("loan_payments") \
    .select(
        F.col("loan_id").cast("int").alias("loan_id"),
        F.to_date("payment_date", "yyyy-MM-dd").alias("payment_date"),
        F.col("payment_amount").cast("double").alias("payment_amount")
    )
loan_payments = add_audit_cols(loan_payments, "loan_payments")

# ---------- CURATED: EXCHANGE RATE ----------
exchange_rate = read_csv("exchange_rate") \
    .select(
        F.to_date("date", "yyyy-MM-dd").alias("date"),
        F.col("usd_pen").cast("double").alias("usd_pen")
    )
exchange_rate = add_audit_cols(exchange_rate, "exchange_rate")

# ---------- CURATED: TRANSACTIONS ----------
tx_raw = read_csv("transactions")

# Parse fecha con 2 formatos: "yyyy-MM-dd HH:mm:ss" y "dd/MM/yyyy"
tx = (tx_raw
    .withColumn("txn_id", F.col("txn_id").cast("long"))
    .withColumn("account_id", F.col("account_id").cast("int"))
    .withColumn("channel_id", F.col("channel_id").cast("int"))
    .withColumn("txn_type", F.col("txn_type").cast("string"))
    .withColumn("amount", F.col("amount").cast("double"))
    .withColumn(
        "txn_ts_parsed",
        F.coalesce(
            F.expr("try_to_timestamp(txn_ts, 'yyyy-MM-dd HH:mm:ss')"),
            F.expr("try_to_timestamp(txn_ts, 'dd/MM/yyyy')"),
            F.expr("try_to_timestamp(txn_ts, 'MM/dd/yyyy')")
        )
    )
    .withColumn("txn_date", F.to_date("txn_ts_parsed"))
    .withColumn("is_bad_ts", F.col("txn_ts_parsed").isNull().cast("int"))
)

# Deduplicación (txn_id debería ser único, pero metimos duplicados intencionales)
# Nos quedamos con el registro más reciente por txn_id (si cambia)
w = F.window  # no lo usamos; solo para evitar confusión
from pyspark.sql.window import Window
w_tx = Window.partitionBy("txn_id").orderBy(F.col("txn_ts_parsed").desc_nulls_last())

tx = (tx
      .withColumn("rn", F.row_number().over(w_tx))
      .filter(F.col("rn") == 1)
      .drop("rn")
)

tx = add_audit_cols(tx, "transactions")

# ---------- WRITE DELTA ----------
def write_delta(df, entity: str, mode: str = "overwrite"):
    out = f"{curated}/{entity}"
    (df.write
       .format("delta")
       .mode(mode)
       .save(out))
    print(f"✅ wrote curated delta: {out}")

# Para load_date 2026-02-17 (full initial), overwrite
write_delta(channels, "channels", "overwrite")
write_delta(products, "products", "overwrite")
write_delta(customers, "customers", "overwrite")
write_delta(accounts, "accounts", "overwrite")
write_delta(loans, "loans", "overwrite")
write_delta(loan_payments, "loan_payments", "overwrite")
write_delta(exchange_rate, "exchange_rate", "overwrite")
write_delta(tx, "transactions", "overwrite")

print("✅ CURATED completed for load_date:", load_date)


# COMMAND ----------

