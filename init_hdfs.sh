#!/bin/bash

echo "Initialisation HDFS"
sleep 10

hdfs dfsadmin -report
if [ $? -ne 0 ]; then
    echo "[ERREUR] HDFS pas accessible"
    exit 1
fi

hdfs dfs -mkdir -p /data/input
hdfs dfs -mkdir -p /data/output

# Jeu complet si present, sinon echantillon fourni dans le depot
CSV=/opt/spark-data/social_media_events.csv
if [ ! -f "$CSV" ]; then
    echo "[INFO] Jeu complet absent : utilisation de l'echantillon (10 000 lignes)"
    CSV=/opt/spark-data/sample_social_media_events.csv
fi

echo "[INFO] Chargement de $CSV dans HDFS..."
hdfs dfs -put -f "$CSV" /data/input/social_media_events.csv

echo "[INFO] Contenu de /data/input :"
hdfs dfs -ls /data/input/

echo "[OK] HDFS initialise."
