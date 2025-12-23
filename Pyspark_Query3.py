# Databricks notebook source
dbutils.widgets.help()

# COMMAND ----------

dbutils.widgets.text(
  "database",
  "db",
  ""
)
db = dbutils.widgets.get("database")

# COMMAND ----------

print(db)

# COMMAND ----------

dbutils.widgets.text("layer","","")
layer = dbutils.widgets.get("layer")

# COMMAND ----------

print(layer)

# COMMAND ----------

dbutils.widgets.dropdown("load_type", "Snapshot",["Snapshot","Incremental"])

load_type = dbutils.widgets.get("load_type")
print(load_type)

# COMMAND ----------

if load_type == "Snapshot":
    print(load_type)
    pass
elif load_type == "Incremental":
    print(load_type)
    pass
else:
    print("nothing")
    pass

# COMMAND ----------

dbutils.widgets.dropdown(
    "Region",
    "APAC",
    ["APAC","AMA","EMEA","AMER","NAM"]
)

selected_region = dbutils.widgets.get("Region")
display(selected_region)

# COMMAND ----------

dbutils.notebook.exit("Success")

# COMMAND ----------

