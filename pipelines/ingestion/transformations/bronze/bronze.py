# libraries
import pyspark.sql.functions as F
from pyspark import pipelines as dp
from pyspark.sql import SparkSession
import json
from databricks.sdk.runtime import dbutils


spark = SparkSession.getActiveSession()

# Définir les variables
RAW_MAIN_RESOURCES_PATH = "/Volumes/seao/db/files/resources"
RAW_COMPLEMENTARY_RESOURCES_PATH = "/Volumes/seao/db/files/avis"
SCHEMA_SAMPLING_RATIO = 1.0     # ratio d'échantillonnage pour inférer le schéma (0.1 => 10%, 1.0 => 100%)
MAX_FILES_PER_TRIGGER = "2"     # nombre maximum de fichiers à traiter par par micro-batch.
RAW_JSON_TEMP_PATH = RAW_MAIN_RESOURCES_PATH   #"/Volumes/seao/db/files/temp/json"   
RAW_XML_TEMP_PATH = RAW_MAIN_RESOURCES_PATH     #"/Volumes/seao/db/files/temp/xml"
# RAW_COMPLEMENTARY_TEMP_PATH = RAW_COMPLEMENTARY_RESOURCES_PATH  #"/Volumes/seao/db/files/temp/avis"  #RAW_COMPLEMENTARY_RESOURCES_PATH
SCHEMA_LOCATION_BASE_PATH = "/Volumes/seao/db/files/schema"
JSON_RESOURCES_SCHEMA_PATH = SCHEMA_LOCATION_BASE_PATH + "/json_resources_schema.json"
XML_AVIS_SCHEMA_PATH = SCHEMA_LOCATION_BASE_PATH + "/xml_avis_schema.json"
XML_DEPENSES_SCHEMA_PATH = SCHEMA_LOCATION_BASE_PATH + "/xml_depenses_schema.json"
XML_CONTRATS_SCHEMA_PATH = SCHEMA_LOCATION_BASE_PATH + "/xml_contrats_schema.json"

# 0) Créer le répertoire schema s'il n'existe pas
dbutils.fs.mkdirs(SCHEMA_LOCATION_BASE_PATH)

# 1) Charger les schéma ou les innférer à partir des fichiers

# 1.1) Fonction pour inférer le schéma des fichier JSON resources
def infer_schema_json_resources():
    schema_json_resources = (
        spark.read
        .option("multiLine", "true")
        .option("recursiveFileLookup", "true")
        .option("pathGlobFilter", "*.json")  # 🔥 filtre propre
        .option("samplingRatio", SCHEMA_SAMPLING_RATIO)     # échantillonne un pourcentage des fichiers
        .json(RAW_JSON_TEMP_PATH)
        .schema
    )
    return schema_json_resources
    
# 1.2) Fonction pour inférer le schema des fichiers XML avis
def infer_schema_xml_avis():
    schema_xml_avis = (
        spark.read
        .format("xml")
        .option("recursiveFileLookup", "true")
        .option("rowTag", "avis")
        .option("pathGlobFilter", "Avis*.xml")
        .option("samplingRatio", SCHEMA_SAMPLING_RATIO)     # échantillonne un pourcentage des fichiers
        .load(RAW_XML_TEMP_PATH)
        .schema
    )
    return schema_xml_avis

# 1.3) Fonction pour inférer le schema des fichiers XML dépenses
def infer_schema_xml_depenses():
    schema_xml_depenses = (
        spark.read
        .format("xml")
        .option("recursiveFileLookup", "true")
        .option("rowTag", "avis")
        .option("pathGlobFilter", "Depense*.xml")
        .option("samplingRatio", SCHEMA_SAMPLING_RATIO)     # échantillonne un pourcentage des fichiers
        .load(RAW_XML_TEMP_PATH)
        .schema
    )
    return schema_xml_depenses

# 1.4) Fonction pour inférer le schema des fichiers XML contrats
def infer_schema_xml_contrats():
    schema_xml_contrats = (
        spark.read
        .format("xml")
        .option("recursiveFileLookup", "true")
        .option("rowTag", "contrat")
        .option("pathGlobFilter", "Contrat*.xml")
        .option("samplingRatio", SCHEMA_SAMPLING_RATIO)   # échantillonne un pourcentage des fichiers
        .load(RAW_XML_TEMP_PATH)
        .schema
    )
    return schema_xml_contrats


# # 1.4) Schema des fichiers JSON complements
# schema_json_complements = (
#     spark.read
#     .option("multiLine", "true")
#     .option("recursiveFileLookup", "true")
#     .option("pathGlobFilter", "*.json")  # 🔥 filtre propre
#     .option("samplingRatio", SCHEMA_SAMPLING_RATIO)     # échantillonne un pourcentage des fichiers
#     .json(RAW_COMPLEMENTARY_TEMP_PATH)
#     .schema
# )

# 1.4) Fonction pour charger les schemas
def load_schema(schema_path, resources_name):
    try:
        # Lecture du schéma persisté
        with open(schema_path, "r") as f:
            return F.StructType.fromJson(json.load(f))
    except:
        # Première fois seulement — inférence complète
        if resources_name == "json_resources":
            schema = infer_schema_json_resources()
        elif resources_name == "xml_avis":
            schema = infer_schema_xml_avis()
        elif resources_name == "xml_depenses":
            schema = infer_schema_xml_depenses()
        elif resources_name == "xml_contrats":
            schema = infer_schema_xml_contrats()
        else:
            raise Exception("schema not found")
        
        # Persistance dans le volume
        with open(schema_path, "w") as f:
            json.dump(schema.jsonValue(), f, indent=2)
            
        return schema
    
# 1.5- Chargement des schemas
schema_json_resources = load_schema(JSON_RESOURCES_SCHEMA_PATH, "json_resources")
schema_xml_avis = load_schema(XML_AVIS_SCHEMA_PATH, "xml_avis")
schema_xml_depenses = load_schema(XML_DEPENSES_SCHEMA_PATH, "xml_depenses")
schema_xml_contrats = load_schema(XML_CONTRATS_SCHEMA_PATH, "xml_contrats")

# 2) Pipeline des tables bronze

# 2.1) Table bronze JSON resources
@dp.table(
    name="bronze_json_resources",
    comment="Bronze JSON avec schéma inféré sur les fichiers")
def bronze_json_resources():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.maxFilesPerTrigger", MAX_FILES_PER_TRIGGER)
        #.option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.schemaLocation", f"{SCHEMA_LOCATION_BASE_PATH}/bronze_json")
        .option("rescuedDataColumn", "_rescued_data")
        .option("multiLine", "true")
        .option("pathGlobFilter", "*.json")
        .schema(schema_json_resources)   # ✅ utilise le schéma inféré
        .load(RAW_JSON_TEMP_PATH)
        .withColumn("source_file_path", F.col("_metadata.file_path"))   # ajoute le chemin du fichier source
        .withColumn("ingested_at", F.current_timestamp())
    )

# 2.2) Table bronze XML avis
@dp.table(
    name="bronze_xml_avis",
    comment="Bronze XML avis avec schéma inféré sur les fichiers"
)
def bronze_xml_avis():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "xml")
        .option("rowTag", "avis")
        .option("pathGlobFilter", "Avis*.xml")
        .option("cloudFiles.maxFilesPerTrigger", MAX_FILES_PER_TRIGGER)
        #.option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.schemaLocation", f"{SCHEMA_LOCATION_BASE_PATH}/bronze_xml_avis")
        .schema(schema_xml_avis)
        .load(RAW_XML_TEMP_PATH)
        .withColumn("source_file_path", F.col("_metadata.file_path"))
        .withColumn("ingested_at", F.current_timestamp())
    )

# 2.3) Table bronze XML depenses
@dp.table(
    name="bronze_xml_depenses",
    comment="Bronze XML depenses avec schéma inféré sur les fichiers"
)
def bronze_xml_depenses():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "xml")
        .option("rowTag", "avis")
        .option("pathGlobFilter", "Depense*.xml")
        .option("cloudFiles.maxFilesPerTrigger", MAX_FILES_PER_TRIGGER)
        #.option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.schemaLocation", f"{SCHEMA_LOCATION_BASE_PATH}/bronze_xml_depenses")
        .schema(schema_xml_depenses)
        .load(RAW_XML_TEMP_PATH)
        .withColumn("source_file_path", F.col("_metadata.file_path"))
        .withColumn("ingested_at", F.current_timestamp())
    )

# 2.4) Table bronze XML contrats
@dp.table(
    name="bronze_xml_contrats",
    comment="Bronze XML contrats avec schéma inféré sur les fichiers"
)
def bronze_xml_contrats():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "xml")
        .option("rowTag", "contrat")
        .option("pathGlobFilter", "Contrat*.xml")
        .option("cloudFiles.maxFilesPerTrigger", MAX_FILES_PER_TRIGGER)
        #.option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.schemaLocation", f"{SCHEMA_LOCATION_BASE_PATH}/bronze_xml_contrats")
        .schema(schema_xml_contrats)
        .load(RAW_XML_TEMP_PATH)
        .withColumn("source_file_path", F.col("_metadata.file_path"))
        .withColumn("ingested_at", F.current_timestamp())
    )

# # 2.5) Table bronze JSON complements
# @dp.table(
#     name="bronze_complements",
#     comment="Bronze JSON complements avec schéma inféré sur les fichiers"
# )
# def bronze_complements():
#     return (
#         spark.readStream.format("cloudFiles")
#         .option("cloudFiles.format", "json")
#         .option("cloudFiles.maxFilesPerTrigger", MAX_FILES_PER_TRIGGER)
#         #.option("cloudFiles.schemaEvolutionMode", "addNewColumns")
#         .option("cloudFiles.schemaLocation", f"{SCHEMA_LOCATION_BASE_PATH}/bronze_complements")
#         .option("rescuedDataColumn", "_rescued_data")
#         .option("multiLine", "true")
#         .option("pathGlobFilter", "*.json")
#         .schema(schema_json_complements)   # ✅ utilise le schéma inféré
#         .load(RAW_COMPLEMENTARY_TEMP_PATH)
#         .withColumn("source_file_path", F.col("_metadata.file_path"))
#         .withColumn("ingested_at", F.current_timestamp())
#     )