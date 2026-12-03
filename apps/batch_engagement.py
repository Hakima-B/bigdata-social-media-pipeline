"""
Batch 1 : Engagement utilisateur (historique)

Calcule le niveau d'activite de chaque utilisateur sur l'ensemble du dataset.
On regarde le nombre d'interactions, le temps total, le nombre de sessions, etc.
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


spark = SparkSession.builder \
    .appName("Batch - Engagement Utilisateur") \
    .master("spark://spark-master:7077") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv(INPUT_PATH, header=True, schema=SCHEMA)

total_rows = df.count()
print(f"\n BATCH 1 : Engagement utilisateur")
print(f"Nombre d'evenements charges : {total_rows}\n")


engagement = df.groupBy("user_id").agg(
    F.count("*").alias("nb_interactions"),
    F.sum("duration_sec").alias("temps_total_sec"),
    F.countDistinct("session_id").alias("nb_sessions"),
    F.round(F.avg("duration_sec"), 2).alias("duree_moyenne_sec"),
    F.countDistinct("platform").alias("nb_plateformes")
).orderBy(F.col("nb_interactions").desc())

print("Top 20 utilisateurs les plus actifs")
engagement.show(20, truncate=False)

print(" Repartition des types d'actions ")
df.groupBy("action").agg(
    F.count("*").alias("nb_total"),
    F.round(F.avg("duration_sec"), 2).alias("duree_moyenne")
).orderBy(F.col("nb_total").desc()).show()


print(" Top 10 par temps total passe ")
engagement.orderBy(F.col("temps_total_sec").desc()).limit(10).show(truncate=False)

output_path = f"{HDFS}/data/output/batch_engagement"
engagement.coalesce(1).write.mode("overwrite").parquet(output_path)
print(f"Resultats sauvegardes dans : {output_path}")


nb_users = engagement.count()
total_time = df.agg(F.sum("duration_sec")).collect()[0][0]
print(f"\nUtilisateurs uniques : {nb_users}")
print(f"Interactions totales : {total_rows}")
print(f"Temps cumule : {total_time}s ({round(total_time/3600, 1)}h)")

spark.stop()
