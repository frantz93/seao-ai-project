"""
Pipeline Delta Live Tables — Couche Silver SEAO
================================================
Tables produites :
  - silver_json_resources
  - silver_json_resources_tenders
  - silver_json_resources_tenderers
  - silver_json_resources_awards
"""

from pyspark import pipelines as dp
import pyspark.sql.functions as F
from pyspark.sql import Window
from pyspark.sql import SparkSession

spark = SparkSession.getActiveSession()


# ─────────────────────────────────────────────
# 1. silver_json_resources
#    Table bronze nettoyée, dédupliquée, enrichie
# ─────────────────────────────────────────────

@dp.table(
    name        = "silver_json_resources",
    comment     = "Releases SEAO issus des fichiers json nettoyées — une ligne par ocid (dernière publication)",
    table_properties = {"quality": "silver"}
)
def silver_json_resources():

    # --- Lecture table bronze ---
    bronze = spark.read.table("seao.db.bronze_json_resources")

    # --- Explosion du tableau releases ---
    df_explode = (
        bronze
        .withColumn("release", F.explode_outer("releases"))
        .drop("releases")
    )

    # --- Nettoyage ---
    df_cleaned = (
        df_explode
        .dropna(subset=["release"])
        .dropna(subset=["release.tender"])
        .dropDuplicates(["release"])
    )

    # --- Sélection et aplatissement des colonnes ---
    df_select_cols = df_cleaned.select(
        F.col("source_file_path").alias("sourceFilePath"),
        F.col("publishedDate"),
        F.col("release.*")
    )

    # --- Filtre sur la dernière publication par ocid ---
    window = Window.partitionBy("ocid").orderBy(F.col("publishedDate").desc())

    df_last_published = (
        df_select_cols
        .withColumn("rn", F.row_number().over(window))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    # --- Génération du numéro SEAO depuis ocid ---
    return df_last_published.withColumn(
        "numeroSEAO",
        F.expr("element_at(split(ocid, '-'), -1)").cast("int")
    )


# ─────────────────────────────────────────────
# 2. silver_json_resources_tenders
#    Table des avis d'appel d'offres
# ─────────────────────────────────────────────

@dp.table(
    name        = "silver_json_resources_tenders",
    comment     = "Avis d'appel d'offres SEAO issus des fichiers json — colonnes métier traduites",
    cluster_by  = ["numeroSEAO", "statut", "categorieSEAO", "datePublication"],
    table_properties = {"quality": "silver"}
)
def silver_json_resources_tenders():

    silver = dp.read("silver_json_resources")

    # --- Mapping des colonnes ---
    map_cols = {
        "numeroSEAO":               F.col("numeroSEAO"),
        "datePublication":          F.col("date"),
        "organisme":                F.col("buyer.name"),
        "titre":                    F.col("tender.title"),
        "status":                   F.col("tender.status"),
        "categorieSEAO1":           F.col("tender.items.description"),
        "categorieSEAO2":           F.col("tender.items.classification.description"),
        "categorieSEAO3":           F.col("tender.items.additionalClassifications.description"),
        "procurementMethod":        F.col("tender.procurementMethod"),
        "mainProcurementCategory":  F.col("tender.mainProcurementCategory"),
        "dateFermeture":            F.col("tender.tenderPeriod.endDate"),
        "hyperlienSEAO":            F.concat(
                                        F.lit("https://seao.gouv.qc.ca/avis-resultat-recherche/consulter?ItemId="),
                                        F.regexp_extract(F.expr("tender.documents[0].url"), r"ItemId=([0-9a-fA-F-]+)", 1)
                                    ),
        "nombreFournisseurs":       F.expr("""
                                           CASE 
                                                WHEN tender.tenderers IS NULL THEN 0
                                                ELSE size(tender.tenderers)
                                            END
                                            """).cast("int"),
        "nombreAdjudications":      F.expr("""
                                           CASE 
                                                WHEN awards IS NULL THEN 0
                                                ELSE size(awards)
                                            END
                                            """).cast("int"),
        "nombreContrats":           F.expr("""
                                           CASE 
                                                WHEN contracts IS NULL THEN 0
                                                ELSE size(contracts)
                                            END
                                            """).cast("int"),
    }

    df_tender = silver.withColumns(map_cols).select(*list(map_cols.keys()))

    # --- Conversion des dates ---
    df_formatted = (
        df_tender
        .withColumn("datePublication", F.to_timestamp(F.col("datePublication"), "yyyy-MM-dd'T'HH:mm:ssXXX"))
        .withColumn("dateFermeture", F.to_timestamp(F.col("dateFermeture"), "yyyy-MM-dd'T'HH:mm:ssXXX"))
    )

    # --- Traduction statut ---
    df_statut = df_formatted.withColumn(
        "statut", F.expr("""
            CASE
                WHEN status = 'active'    THEN 'actif'
                WHEN status = 'cancelled' THEN 'annulé'
                WHEN status = 'complete'  THEN 'terminé'
                ELSE NULL
            END
        """)
    ).drop("status")

    # --- Résolution catégorie SEAO ---
    df_categorie = (
        df_statut
        .withColumn(
        "categorieSEAO", F.expr("""
            CASE
                WHEN categorieSEAO1[0]    RLIKE '^[A-Z]+[0-9]+ - ' THEN categorieSEAO1[0]
                WHEN categorieSEAO2[0]    RLIKE '^[A-Z]+[0-9]+ - ' THEN categorieSEAO2[0]
                WHEN categorieSEAO3[0][0] RLIKE '^[A-Z]+[0-9]+ - ' THEN categorieSEAO3[0][0]
                ELSE NULL
            END
        """))
        .drop("categorieSEAO1", "categorieSEAO2", "categorieSEAO3")
        .withColumn("categorieSEAO", F.regexp_replace(F.col("categorieSEAO"), "\u2019", "'"))
    )

    # --- Traduction type d'appel ---
    df_type = df_categorie.withColumn(
        "type", F.expr("""
            CASE
                WHEN procurementMethod = 'open'      THEN 'ouvert'
                WHEN procurementMethod = 'selective' THEN 'restreint'
                WHEN procurementMethod = 'limited'   THEN 'sur invitation'
                WHEN procurementMethod = 'direct'    THEN 'gré à gré'
                ELSE NULL
            END
        """)
    ).drop("procurementMethod")

    # --- Traduction nature du marché ---
    df_nature = df_type.withColumn(
        "nature", F.expr("""
            CASE
                WHEN mainProcurementCategory = 'goods'    THEN 'biens'
                WHEN mainProcurementCategory = 'works'    THEN 'travaux'
                WHEN mainProcurementCategory = 'services' THEN 'services'
                ELSE NULL
            END
        """)
    ).drop("mainProcurementCategory")

    # --- Ajout de la colonne itemid
    df_itemid = (
        df_nature
        .withColumn("itemid", F.regexp_extract(F.col("hyperlienSEAO"), r"ItemId=([0-9a-fA-F-]+)", 1))
    )

    # --- Ajout de la de description des avis ---
    bronze_complement_avis = spark.table("seao.db.raw_complement_avis")
    avis_description = bronze_complement_avis.select("itemid", F.col("description_html").alias("description"))
    df_final = (
        df_itemid
        .join(avis_description, ["itemid"], "left")
    )

    # --- Retourne le tableau ---
    return (
        df_final
    )


# ─────────────────────────────────────────────
# 3. silver_json_resources_tenderers
#    Table des fournisseurs soumissionnaires
# ─────────────────────────────────────────────

@dp.table(
    name        = "silver_json_resources_tenderers",
    comment     = "Fournisseurs soumissionnaires SEAO avec coordonnées",
    cluster_by = ["numeroSEAO", "idOrganisation", "ville"],  # ← liquid clustering
    table_properties = {"quality": "silver"}
)
def silver_json_resources_tenderers():

    silver = dp.read("seao.db.silver_json_resources")

    # --- Explosion des tenderers ---
    df_tenderers = (
        silver
        .select("numeroSEAO", F.col("tender.tenderers").alias("tenderers"))
        .withColumn("tenderer", F.explode_outer("tenderers"))
        .select(
            F.col("numeroSEAO"),
            F.col("tenderer.id").alias("idOrganisation"),
            F.col("tenderer.name").alias("nomOrganisation"),
        )
        .filter(F.col("idOrganisation").isNotNull())  # ← exclure les tenderers sans id
        .dropDuplicates()
    )

    # --- Explosion des parties (coordonnées) ---
    df_parties = (
        silver
        .select("numeroSEAO", "parties")
        .withColumn("party", F.explode_outer("parties"))
        .select(
            F.col("numeroSEAO"),
            F.col("party.id").alias("idPartie"),
            F.col("party.address.streetAddress").alias("adresse1"),
            F.col("party.address.countryName").alias("pays"),
            F.col("party.address.locality").alias("ville"),
            F.col("party.address.region").alias("province"),
            F.col("party.address.postalCode").alias("codePostal"),
            F.col("party.details.NEQ").alias("neq"),
        )
        .filter(F.col("idPartie").isNotNull())  # ← exclure les parties sans id
        .dropDuplicates()
    )

    # --- Jointure tenderers ↔ parties ---
    df_tenderers_enriched = (
        df_tenderers
        .join(
            df_parties,
            (df_tenderers.numeroSEAO    == df_parties.numeroSEAO) &
            (df_tenderers.idOrganisation == df_parties.idPartie),
            "left"
        )
        .drop(df_parties.numeroSEAO, df_parties.idPartie)
        .filter(F.col("numeroSEAO").isNotNull())
        .filter(F.col("idPartie").isNotNull())
        .filter(F.col("idOrganisation").isNotNull())
    )

    # --- Formater la colonne neq en int ---
    df_tenderers_formatted = df_tenderers_enriched.withColumn("neq", F.col("neq").cast("int"))

    # --- Supprimer les doublons ---
    df_tenderers_final = df_tenderers_formatted.dropDuplicates()

    # --- Retourner le tableau final---
    return (
        df_tenderers_final
    )

# ─────────────────────────────────────────────
# 4. silver_json_resources_awards
#    Table des adjudications et contrats
# ─────────────────────────────────────────────

@dp.table(
    name        = "silver_json_resources_awards",
    comment     = "Adjudications et contrats SEAO — fournisseurs retenus",
    cluster_by = ["numeroSEAO", "idOrganisation", "dateAdjudication"],  # ← liquid clustering
    table_properties = {"quality": "silver"}
)
def silver_json_resources_awards():

    silver = dp.read("seao.db.silver_json_resources")

    # --- Explosion des awards ---
    df_awards = (
        silver
        .select("numeroSEAO", "awards")
        .withColumn("award", F.explode_outer("awards"))
        .select(
            F.col("numeroSEAO"),
            F.col("award.id").alias("idAdjudication"),
            F.col("award.date").alias("dateAdjudication"),
            F.col("award.status").alias("statutAdjudication"),
            F.col("award.suppliers"),
            F.col("award.value.amount").alias("montantContrat"),
        )
        .filter(F.col("idAdjudication").isNotNull())  # ← exclure les adjudications sans id
        .dropDuplicates(["numeroSEAO", "idAdjudication"])
    )

    # --- Explosion des contracts ---
    df_contracts = (
        silver
        .select("numeroSEAO", "contracts")
        .withColumn("contract", F.explode_outer("contracts"))
        .select(
            F.col("numeroSEAO"),
            F.col("contract.id").alias("idContrat"),
            F.col("contract.awardID").alias("idAdjudication"),
            F.col("contract.dateSigned").alias("dateSignatureContrat"),
            F.col("contract.period.endDate").alias("dateFinContrat"),
            F.col("contract.status").alias("statutContrat"),
            F.col("contract.value.amount").alias("montantFinalContrat"),
        )
        .filter(F.col("idContrat").isNotNull())  # ← exclure les contrats sans id
        .dropDuplicates(["numeroSEAO", "idContrat"])
    )

    # --- Jointure awards ↔ contracts ---
    df_awards_contracts = (
        df_awards
        .join(df_contracts, ["numeroSEAO", "idAdjudication"], "left")
    )

    # --- Explosion des suppliers ---
    df_awards_contracts_explode = (
        df_awards_contracts
        .withColumn("supplier", F.explode_outer("suppliers"))
        .withColumn("idOrganisation", F.col("supplier.id"))
        .drop("suppliers", "supplier")
        .filter(F.col("idOrganisation").isNotNull())    # ← exclure les adjudications non liées à un fournisseur
        .dropDuplicates(["numeroSEAO", "idAdjudication", "idContrat", "idOrganisation"])
    )

    # --- Formattage des colonnes de date ---
    df_awards_contracts_formatted = (
        df_awards_contracts_explode
        .withColumn("dateAdjudication", F.to_timestamp(F.col("dateAdjudication"), "yyyy-MM-dd'T'HH:mm:ssXXX"))
        .withColumn("dateSignatureContrat", F.to_timestamp(F.col("dateSignatureContrat"), "yyyy-MM-dd'T'HH:mm:ssXXX"))
        .withColumn("dateFinContrat", F.to_timestamp(F.col("dateFinContrat"), "yyyy-MM-dd'T'HH:mm:ssXXX"))
    )

    # --- Nettoyage de la table (suppression des doublons et filtrage) ---
    df_awards_contracts_final = (
        df_awards_contracts_explode
        .filter(F.col("idAdjudication").isNotNull())  # ← exclure les lignes sans idenfifiant d'adjudication
        .filter(F.col("idContrat").isNotNull())  # ← exclure les contrats sans id
        .filter(F.col("idOrganisation").isNotNull())    # ← exclure les adjudications non liées à un fournisseur
        .dropDuplicates()
    )

    # --- Retourner la table finale ---
    return (
        df_awards_contracts_final
    )



# ─────────────────────────────────────────────
# 5. silver_json_resources_bids
#    Table des bids
# ─────────────────────────────────────────────

@dp.table(
    name        = "silver_json_resources_bids",
    comment     = "Soumissions des fournisseurs aux appels d'offres",
    cluster_by = ["numeroSEAO", "idOrganisation"],  # ← liquid clustering
    table_properties = {"quality": "silver"}
)
def silver_json_resources_bids():

    silver = dp.read("seao.db.silver_json_resources")

    # --- Explosion des bids ---
    df_bids = (
        silver
        .select("numeroSEAO", "bids")
        .withColumn("bid", F.explode_outer("bids"))
        .select(
            F.col("numeroSEAO"),
            F.col("bid.id").alias("idOrganisation"),
            F.col("bid.admissible"),
            F.col("bid.conform").alias("conforme"),
            F.col("bid.relatedLots").alias("lots"),
            F.col("bid.value").alias("montantSoumis"),
            F.col("bid.valueUnit").alias("montantSoumisUnite")
            )
        .drop("bids")
        .filter(F.col("idOrganisation").isNotNull())  # ← exclure les bids sans id de fournisseurs
        .dropDuplicates()
    )

    # Mapping des unités des montants soumis
    unit_map = {
        "1": "CAD",
        "2": "$/année",
        "3": "$/km",
        "4": "$/L",
        "5": "$EA",
        "6": "$L",
        "7": "$US",
        "8": "%",
        "9": "$/TM",
        "10": "$/h",
        "11": "points",
        "12": "$/m3",
        "13": "$/m2",
        "14": "$/kg"
    }

    unit_map_expr = F.create_map(
        *[item for kv in unit_map.items() for item in (F.lit(kv[0]), F.lit(kv[1]))]
    )

    df_bids_mapped = df_bids.withColumn(
        "montantSoumisUnite",
        F.coalesce(
            unit_map_expr[F.col("montantSoumisUnite").cast("string")],
            F.lit("autre")
        )
    )

    # --- Retourner la table finale ---
    return (
        df_bids_mapped
    )