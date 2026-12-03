"""
Batch 2 : Preferences par tranche d'age

Analyse les plateformes et thematiques les plus populaires
selon les groupes d'age. On utilise des fenetres (Window)
pour classer et identifier les preferences de chaque generation.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# Chemins HDFS (le CSV est charge dans HDFS par init_hdfs.sh)
HDFS = "hdfs://namenode:9000"
INPUT_PATH = f"{HDFS}/data/input/social_media_events.csv"

# Schema explicite : evite une 2e lecture complete du fichier (inferSchema)
SCHEMA = StructType([
    StructField("user_id", IntegerType()),
    StructField("timestamp", StringType()),
    StructField("platform", StringType()),
    StructField("action", StringType()),
    StructField("session_id", IntegerType()),
    StructField("device", StringType()),
    StructField("country", StringType()),
    StructField("age_group", StringType()),
    StructField("lifestyle", StringType()),
    StructField("topic", StringType()),
    StructField("duration_sec", IntegerType()),
    StructField("sentiment", IntegerType())
])
from pyspark.sql.window import Window


spark = SparkSession.builder \
    .appName("Batch - Preferences par age") \
    .master("spark://spark-master:7077") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv(INPUT_PATH, header=True, schema=SCHEMA)

print(f"\nBATCH 2 : Preferences par tranche d'age")
print(f"Lignes chargees : {df.count()}")
print(f"Tranches d'age : {[r['age_group'] for r in df.select('age_group').distinct().collect()]}\n")


plateforme_age = df.groupBy("age_group", "platform").agg(
    F.count("*").alias("nb_interactions"),
    F.round(F.avg("duration_sec"), 2).alias("duree_moyenne")
)

w = Window.partitionBy("age_group").orderBy(F.col("nb_interactions").desc())
plateforme_age = plateforme_age.withColumn("rang", F.row_number().over(w))

print(" Plateforme preferee par tranche d'age (top 1) ")
plateforme_age.filter(F.col("rang") == 1).drop("rang").show()

print(" Detail complet (age_group x platform) ")
plateforme_age.orderBy("age_group", "rang").show(30, truncate=False)


topic_age = df.groupBy("age_group", "topic").agg(
    F.count("*").alias("nb_interactions"),
    F.round(F.avg("sentiment"), 3).alias("sentiment_moyen")
)

w2 = Window.partitionBy("age_group").orderBy(F.col("nb_interactions").desc())
topic_age = topic_age.withColumn("rang", F.row_number().over(w2))

print(" Top 3 thematiques par tranche d'age ")
topic_age.filter(F.col("rang") <= 3).orderBy("age_group", "rang").show(20, truncate=False)


device_age = df.groupBy("age_group", "device").agg(
    F.count("*").alias("nb_interactions")
)
w3 = Window.partitionBy("age_group").orderBy(F.col("nb_interactions").desc())
device_age = device_age.withColumn("rang", F.row_number().over(w3))

print(" Appareil principal par tranche d'age ")
device_age.filter(F.col("rang") == 1).drop("rang").show()


print(" Distribution lifestyle par tranche d'age ")
df.groupBy("age_group", "lifestyle").agg(
    F.count("*").alias("nb_interactions")
).orderBy("age_group", F.col("nb_interactions").desc()).show(40, truncate=False)


output_path = f"{HDFS}/data/output/batch_preferences_age"
plateforme_age.coalesce(1).write.mode("overwrite").parquet(output_path)
print(f"Resultats sauvegardes dans : {output_path}")

spark.stop()
