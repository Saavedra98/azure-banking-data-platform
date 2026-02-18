# Databricks notebook source
# Databricks notebook source
client_id = dbutils.secrets.get(scope='banking-secret-scope', key='client-id')
tenant_id = dbutils.secrets.get(scope='banking-secret-scope', key='tenant-id')
client_secret = dbutils.secrets.get(scope='banking-secret-scope', key='client-secret')

spark.conf.set("fs.azure.account.auth.type.standeanbankdatalake.dfs.core.windows.net", "OAuth")
spark.conf.set("fs.azure.account.oauth.provider.type.standeanbankdatalake.dfs.core.windows.net", "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
spark.conf.set("fs.azure.account.oauth2.client.id.standeanbankdatalake.dfs.core.windows.net", client_id)
spark.conf.set("fs.azure.account.oauth2.client.secret.standeanbankdatalake.dfs.core.windows.net", client_secret)
spark.conf.set("fs.azure.account.oauth2.client.endpoint.standeanbankdatalake.dfs.core.windows.net", 
               f"https://login.microsoftonline.com/{tenant_id}/oauth2/token")


# COMMAND ----------

display(dbutils.fs.ls("abfss://raw@standeanbankdatalake.dfs.core.windows.net/banking/"))


# COMMAND ----------

