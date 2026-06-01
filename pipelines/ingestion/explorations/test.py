# Databricks notebook source
# MAGIC %md
# MAGIC # _Clean bronze_complements table_

# COMMAND ----------

# libraries
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, ArrayType

# COMMAND ----------

# Count number of files in the directory /Volumes/seao/db/files/avis
files = dbutils.fs.ls("/Volumes/seao/db/files/avis")
df = spark.createDataFrame([(len(files),)], ["file_count"])
print(f"There are {df.collect()[0]['file_count']} files in the directory /Volumes/seao/db/files/avis")

# Count the number of lines in the bronze_complements table
df = spark.sql("SELECT COUNT(*) FROM seao.db.bronze_complements")
print(f"There are {df.collect()[0]['COUNT(*)']} lines in the bronze_complements table")

# COMMAND ----------

df = spark.sql("SELECT COUNT(*) FROM seao.db.bronze_json_resources")
print(f"There are {df.collect()[0]['COUNT(*)']} lines in the bronze_json_resources table")

# COMMAND ----------

# Function to flatten and explode tables

def flatten_and_explode(df):
    while True:
        complex_fields = [
            (field.name, field.dataType)
            for field in df.schema.fields
            if isinstance(field.dataType, (StructType, ArrayType))
        ]

        if not complex_fields:
            break

        col_name, dtype = complex_fields[0]

        # 🔹 STRUCT → flatten
        if isinstance(dtype, StructType):
            expanded = [
                F.col(f"{col_name}.{f.name}").alias(f"{col_name}_{f.name}")
                for f in dtype.fields
            ]
            df = df.select("*", *expanded).drop(col_name)

        # 🔹 ARRAY → explode
        elif isinstance(dtype, ArrayType):
            df = df.withColumn(col_name, F.explode_outer(col_name))

    return df


# COMMAND ----------

# flatten apiData in bronze_complements
bronze_complements_flat = df.select(
    "*",
    *[
        F.col(f"apiData.{field.name}").alias(f"{field.name}")
        for field in df.schema["apiData"].dataType.fields
    ]
).drop("apiData")
display(bronze_complements_flat)

# COMMAND ----------

# Flatten and explode the bronze_complements table
df = spark.read.table("seao.db.bronze_complements")
df_bronze_complements_flat = flatten_and_explode(df)
display(df_bronze_complements_flat)


# COMMAND ----------

import pyspark.sql.functions as F

# Explode releases in the bronze_json_resources table
df = spark.read.table("seao.db.bronze_json_resources")
bronze_json_resources_explode = df.withColumn("releases", F.explode_outer("releases"))
display(bronze_json_resources_explode)

# COMMAND ----------

# Explode releases.parties, group by roles, and select roles from bronze_json_resources_explode
df_parties_roles = bronze_json_resources_explode.withColumn(
    "party", F.explode_outer("releases.parties")
).select(
    "party.roles"
).groupBy(
    "roles"
).count()

display(df_parties_roles)

# COMMAND ----------

bronze_json_resources_explode.select("releases.ocid").show()

# COMMAND ----------

df_ocid_counts = bronze_json_resources_explode.groupBy("releases.ocid").count()
df_filtered = df_ocid_counts.filter(F.col("count") > 2)
display(df_filtered)

# COMMAND ----------

df_filtered_ocid = bronze_json_resources_explode.filter(F.col("releases.ocid") == "ocds-ec9k95-20067081")
display(df_filtered_ocid.select(
    F.col("releases.ocid"),
    F.col("releases.tender.numberOfTenderers"),
    F.col("releases.awards.value.amount"),
    F.col("releases.awards.value.currency"),
    F.col("releases.awards.suppliers.name")
))

# COMMAND ----------

df = df_filtered_ocid.select("releases").dropDuplicates()
display(df)

# COMMAND ----------

df1 = df.filter("releases.id = 20260210165820").selectExpr("releases as releases_1")
df2 = df.filter("releases.id = 20250428190511").selectExpr("releases as releases_2")

df_compare = df1.crossJoin(df2)

# COMMAND ----------

display(df_compare)

# COMMAND ----------

from pyspark.sql.functions import to_json, from_json
from pyspark.sql.types import MapType, StringType

df_map = df_compare.select(
    from_json(to_json("releases_1"), MapType(StringType(), StringType())).alias("map1"),
    from_json(to_json("releases_2"), MapType(StringType(), StringType())).alias("map2")
)

from pyspark.sql.functions import map_keys, array_union

df_keys = df_map.withColumn(
    "all_keys",
    array_union(map_keys("map1"), map_keys("map2"))
)

df_diff = df_keys.selectExpr("""
    filter(
        transform(all_keys, k -> struct(
            k as key,
            map1[k] as value_1,
            map2[k] as value_2,
            map1[k] != map2[k] as is_different
        )),
        x -> x.is_different = true
    ) as differences
""")

display(df_diff)

# COMMAND ----------

display(
    bronze_json_resources_explode.select("releases.contracts.status").groupBy("status").count()
)

# COMMAND ----------

display(
    bronze_json_resources_explode.select("releases.awards.suppliers.name").groupBy("name").count()
)

# COMMAND ----------

df_filtered_status = bronze_json_resources_explode.filter(
    F.col("releases.contracts.status") == F.array(F.lit("active"), F.lit("active"))
)
display(df_filtered_status)

# COMMAND ----------

df_filtered_status = bronze_json_resources_explode.filter(
    F.col("releases.awards.suppliers.name") == F.array(F.array(
        F.lit("TRANSITION SERVICES CONSEILS INC.")), F.array(
            F.lit("Levio Conseils inc.")))
)
display(df_filtered_status)

# COMMAND ----------

df = df_bronze_json_resources_flat.select(
    F.col("releases_ocid"),
    F.col("releases_tender_numberOfTenderers"),
    F.col("releases_awards_value_amount"),
    F.col("releases_awards_value_currency"),
    F.col("releases_awards_suppliers_name")
)

# COMMAND ----------

display(df)

# COMMAND ----------

# Flatten and explode the silver_xml_resources table
df = spark.read.table("seao.db.silver_xml_resources")
df_silver_xml_resources_flat = flatten_and_explode(df)
display(df_silver_xml_resources_flat)

# COMMAND ----------

bronze_xml_avis = spark.read.table("seao.db.bronze_xml_avis")
display(bronze_xml_avis.limit(1))


# COMMAND ----------

# flatten fournisseurs in bronze_xml_avis
bronze_xml_avis_flat = df.select(
    "*",
    *[
        F.col(f"fournisseurs.{field.name}").alias(f"{field.name}")
        for field in df.schema["fournisseurs"].dataType.fields
    ]
).drop("fournisseurs")

bronze_xml_avis_explode = bronze_xml_avis_flat.withColumn("fournisseur", F.explode_outer("fournisseur"))

# display(bronze_xml_avis_explode.select("fournisseur.montantssoumisunite"))
display(
    bronze_xml_avis_explode.filter(
        (F.col("fournisseur.montantssoumisunite") == 2) & \
        (F.col("fournisseur.adjudicataire") == 1) & 
        (F.col("fournisseur.montanttotalcontrat") != 0)
    ).select("fournisseur")
)


# COMMAND ----------

bronze_xml_avis.printSchema()

# COMMAND ----------

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

try:
    endpoints = w.vector_search_endpoints.list_endpoints()
    print(f"✅ Vector Search disponible : {len(list(endpoints))} endpoints")
except Exception as e:
    print(f"❌ Vector Search non disponible : {e}")

# COMMAND ----------

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

# Lister les modèles d'embeddings disponibles
models = w.serving_endpoints.list()
for model in models:
    print(model.name)

# COMMAND ----------

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

response = w.serving_endpoints.query(
    name="databricks-qwen3-embedding-0-6b",
    input=["Services professionnels de consultation en ingénierie civile"]
)

embedding = response.data[0].embedding
print(f"Dimensions : {len(embedding)}")
print(f"Premiers vecteurs : {embedding[:5]}")
