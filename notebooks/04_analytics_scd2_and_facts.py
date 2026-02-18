# Databricks notebook source
dbutils.widgets.text("load_init", "")
dbutils.widgets.text("load_inc", "")

load_init = dbutils.widgets.get("load_init") or "2026-02-17"
load_inc  = dbutils.widgets.get("load_inc")  or "2026-02-18"


# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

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
curated = f"abfss://curated@{storage}.dfs.core.windows.net/banking"
analytics = f"abfss://analytics@{storage}.dfs.core.windows.net/banking"
raw = f"abfss://raw@{storage}.dfs.core.windows.net/banking"

# load dates
# load_init = "2026-02-17"
# load_inc  = "2026-02-18"

# ---------- Read curated dimensions ----------
cust_cur = spark.read.format("delta").load(f"{curated}/customers") \
    .select("customer_id","first_name","last_name","age","city","segment")

accounts = spark.read.format("delta").load(f"{curated}/accounts")
products = spark.read.format("delta").load(f"{curated}/products")
channels = spark.read.format("delta").load(f"{curated}/channels")

tx = spark.read.format("delta").load(f"{curated}/transactions")

# ---------- DimCustomer SCD2 ----------
dim_customer_path = f"{analytics}/dim_customer"

def hash_cols(df):
    return F.sha2(F.concat_ws("||",
        F.coalesce(F.col("first_name").cast("string"), F.lit("")),
        F.coalesce(F.col("last_name").cast("string"), F.lit("")),
        F.coalesce(F.col("age").cast("string"), F.lit("")),
        F.coalesce(F.col("city").cast("string"), F.lit("")),
        F.coalesce(F.col("segment").cast("string"), F.lit(""))
    ), 256)

# (A) Initial load: create dim_customer as SCD2
dim_init = (cust_cur
    .withColumn("customer_sk", F.monotonically_increasing_id())
    .withColumn("effective_from", F.lit(load_init).cast("date"))
    .withColumn("effective_to", F.lit("9999-12-31").cast("date"))
    .withColumn("is_current", F.lit(1))
    .withColumn("attr_hash", hash_cols(cust_cur))
)

# overwrite first time
(dim_init.write.format("delta").mode("overwrite").save(dim_customer_path))
print("✅ dim_customer initial (SCD2) created")

# (B) Incremental changes: read customers day=18 from RAW to detect changes/new
y, m, d = load_inc.split("-")
cust_inc_raw_path = f"{raw}/customers/year={y}/month={m}/day={d}"

cust_inc = (spark.read.option("header", True).csv(cust_inc_raw_path)
    .select(
        F.col("customer_id").cast("int").alias("customer_id"),
        F.col("first_name").cast("string").alias("first_name"),
        F.col("last_name").cast("string").alias("last_name"),
        F.col("age").cast("int").alias("age"),
        F.col("city").cast("string").alias("city"),
        F.col("segment").cast("string").alias("segment")
    )
    .withColumn("attr_hash", hash_cols(F.col("first_name").alias("first_name")))
)

# Fix hash_cols use (build on cust_inc)
cust_inc = cust_inc.drop("attr_hash").withColumn("attr_hash", F.sha2(F.concat_ws("||",
        F.coalesce(F.col("first_name").cast("string"), F.lit("")),
        F.coalesce(F.col("last_name").cast("string"), F.lit("")),
        F.coalesce(F.col("age").cast("string"), F.lit("")),
        F.coalesce(F.col("city").cast("string"), F.lit("")),
        F.coalesce(F.col("segment").cast("string"), F.lit(""))
    ), 256))

dim_tbl = DeltaTable.forPath(spark, dim_customer_path)
dim_df = spark.read.format("delta").load(dim_customer_path).filter("is_current = 1") \
    .select("customer_id","attr_hash")

# identify changed or new
chg = (cust_inc.alias("s")
    .join(dim_df.alias("t"), on="customer_id", how="left")
    .withColumn("change_type",
        F.when(F.col("t.customer_id").isNull(), F.lit("NEW"))
         .when(F.col("s.attr_hash") != F.col("t.attr_hash"), F.lit("CHANGED"))
         .otherwise(F.lit("NO_CHANGE"))
    )
    .filter("change_type in ('NEW','CHANGED')")
    .select("s.*","change_type")
)

chg_count = chg.count()
print("customers NEW/CHANGED:", chg_count)

if chg_count > 0:
    # close current records for CHANGED
    dim_tbl.alias("t").merge(
        chg.filter("change_type='CHANGED'").select("customer_id").alias("s"),
        "t.customer_id = s.customer_id AND t.is_current = 1"
    ).whenMatchedUpdate(set={
        "effective_to": F.date_sub(F.lit(load_inc).cast("date"), 1),
        "is_current": F.lit(0)
    }).execute()

    # insert new current records (NEW + CHANGED)
    new_rows = (chg
        .drop("change_type")
        .withColumn("customer_sk", F.monotonically_increasing_id())
        .withColumn("effective_from", F.lit(load_inc).cast("date"))
        .withColumn("effective_to", F.lit("9999-12-31").cast("date"))
        .withColumn("is_current", F.lit(1))
    )

    (new_rows.write.format("delta").mode("append").save(dim_customer_path))
    print("✅ dim_customer SCD2 updated for", load_inc)

# ---------- Other dims (simple) ----------
(dim_accounts := accounts.select("account_id","customer_id","product_id","open_date").dropDuplicates()
 ).write.format("delta").mode("overwrite").save(f"{analytics}/dim_account")

(products.select("product_id","product_name","currency").dropDuplicates()
 ).write.format("delta").mode("overwrite").save(f"{analytics}/dim_product")

(channels.select("channel_id","channel_name").dropDuplicates()
 ).write.format("delta").mode("overwrite").save(f"{analytics}/dim_channel")

# ---------- dim_date from transactions ----------
dim_date = (tx.select(F.col("txn_date").alias("date"))
    .where("date is not null")
    .dropDuplicates()
    .withColumn("date_key", F.date_format("date","yyyyMMdd").cast("int"))
    .withColumn("year", F.year("date"))
    .withColumn("month", F.month("date"))
    .withColumn("day", F.dayofmonth("date"))
    .withColumn("day_name", F.date_format("date","EEEE"))
)
dim_date.write.format("delta").mode("overwrite").save(f"{analytics}/dim_date")

# ---------- Fact: fact_transactions (join SK from SCD2) ----------
dim_customer_current = spark.read.format("delta").load(dim_customer_path) \
    .select("customer_sk","customer_id","effective_from","effective_to")

fact = (tx.alias("t")
    .join(accounts.select("account_id","customer_id").alias("a"), on="account_id", how="left")
    .join(dim_customer_current.alias("dc"),
          (F.col("a.customer_id") == F.col("dc.customer_id")) &
          (F.col("t.txn_date") >= F.col("dc.effective_from")) &
          (F.col("t.txn_date") <= F.col("dc.effective_to")),
          "left")
    .join(dim_date.select("date","date_key").alias("dd"), F.col("t.txn_date") == F.col("dd.date"), "left")
    .select(
        F.col("t.txn_id").cast("long").alias("txn_id"),
        F.col("dc.customer_sk").cast("long").alias("customer_sk"),
        F.col("t.account_id").cast("int").alias("account_id"),
        F.col("t.channel_id").cast("int").alias("channel_id"),
        F.col("t.txn_type").alias("txn_type"),
        F.col("t.amount").cast("double").alias("amount"),
        F.col("dd.date_key").cast("int").alias("date_key"),
        F.col("t.txn_ts_parsed").alias("txn_ts"),
        F.col("t.load_date").alias("load_date")
    )
)

fact.write.format("delta").mode("overwrite").save(f"{analytics}/fact_transactions")
print("✅ analytics layer created: dims + fact")


# COMMAND ----------

print("dim_customer:", spark.read.format("delta").load(f"{analytics}/dim_customer").count())
print("fact_transactions:", spark.read.format("delta").load(f"{analytics}/fact_transactions").count())
display(spark.read.format("delta").load(f"{analytics}/dim_customer").orderBy(F.col("customer_id"), F.col("effective_from")).limit(20))


# COMMAND ----------

