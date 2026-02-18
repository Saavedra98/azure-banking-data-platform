# Databricks notebook source
dbutils.widgets.text("load_date", "")
load_date = dbutils.widgets.get("load_date") or "2026-02-18"

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ---------- AUTH (igual que tú) ----------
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

# load_date = "2026-02-18"
y, m, d = load_date.split("-")

tx_raw_path = f"{raw}/transactions/year={y}/month={m}/day={d}"
tx_delta_path = f"{curated}/transactions"

def add_audit_cols(df):
    return (df
        .withColumn("load_date", F.lit(load_date).cast("date"))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_entity", F.lit("transactions"))
        .withColumn("source_path", F.lit(tx_raw_path))
    )

# ---------- READ INCREMENTAL CSV ----------
tx_raw = (spark.read
          .option("header", True)
          .csv(tx_raw_path))

# ---------- CLEAN + PARSE ----------
tx_inc = (tx_raw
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

# Dedup within incoming batch
w = Window.partitionBy("txn_id").orderBy(F.col("txn_ts_parsed").desc_nulls_last())
tx_inc = (tx_inc
    .withColumn("rn", F.row_number().over(w))
    .filter("rn = 1")
    .drop("rn")
)

tx_inc = add_audit_cols(tx_inc)

# ---------- MERGE INTO DELTA ----------
from delta.tables import DeltaTable

target = DeltaTable.forPath(spark, tx_delta_path)

(
  target.alias("t")
  .merge(
      tx_inc.alias("s"),
      "t.txn_id = s.txn_id"
  )
  .whenMatchedUpdateAll()
  .whenNotMatchedInsertAll()
  .execute()
)

print("✅ MERGE completed for transactions load_date:", load_date)

# quick checks
tcount = spark.read.format("delta").load(tx_delta_path).count()
incount = tx_inc.count()
print("target count (after merge):", tcount)
print("incoming batch rows:", incount)
