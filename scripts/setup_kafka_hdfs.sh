#!/bin/bash
# Préparation de l'environnement : dossiers HDFS, broker Kafka (KRaft) et topics
# Usage : KAFKA_DIR=/chemin/vers/kafka ./scripts/setup_kafka_hdfs.sh
# 1. Démarrage HDFS (déjà actif si NameNode/DataNode tournent)
# start-dfs.sh
hdfs dfs -mkdir -p /user/ids/alerts
hdfs dfs -mkdir -p /user/ids/checkpoints

# 2. Formatage KRaft (si /tmp a été vidé au redémarrage) & démarrage Kafka
# dossier d'installation de Kafka (à adapter avec la variable KAFKA_DIR)
KAFKA_DIR="${KAFKA_DIR:-$HOME/kafka}"
if [ ! -f /tmp/kraft-combined-logs/meta.properties ]; then
  CLUSTER_ID=$($KAFKA_DIR/bin/kafka-storage.sh random-uuid)
  $KAFKA_DIR/bin/kafka-storage.sh format -t $CLUSTER_ID -c $KAFKA_DIR/config/kraft/server.properties
fi
$KAFKA_DIR/bin/kafka-server-start.sh -daemon $KAFKA_DIR/config/kraft/server.properties
sleep 3

# 3. Création des topics obligatoires (3 partitions pour le parallélisme Spark Streaming)
$KAFKA_DIR/bin/kafka-topics.sh --create --if-not-exists --topic network-events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
$KAFKA_DIR/bin/kafka-topics.sh --create --if-not-exists --topic intrusion-alerts --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1