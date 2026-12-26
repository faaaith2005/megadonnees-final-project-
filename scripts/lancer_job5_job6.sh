#!/bin/bash
# Lancement des Jobs 5 (alertes -> Kafka + HDFS) et 6 (supervision) - membre D
# Prérequis : Kafka (localhost:9092) avec les topics network-events et intrusion-alerts,
#             HDFS (hdfs://localhost:9000) démarré, modèle dans modele_final/, données dans sortie/test
# Usage : ./scripts/lancer_job5_job6.sh job5|job6|producteur [intervalle_ms] [nb_evenements]
cd "$(dirname "$0")/.."

# HDFS en mode d'authentification simple : Spark écrit sous l'identité du propriétaire de HDFS
export HADOOP_USER_NAME=${HADOOP_USER_NAME:-hduser}

# compilation et classpath (une seule fois)
mvn -q -B compile
[ -f target/cp.txt ] || mvn -q -B dependency:build-classpath -Dmdep.outputFile=target/cp.txt

lancer() {
  java -Xmx4g --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED \
    --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED \
    --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED \
    -cp "target/classes:$(cat target/cp.txt)" "$@"
}

case "$1" in
  job5)       TRIGGER=${TRIGGER:-"5 seconds"}  lancer Job5Alertes ;;
  job6)       TRIGGER=${TRIGGER:-"10 seconds"} lancer Job6Supervision ;;
  producteur) lancer Job3Producer "${2:-100}" "${3:-600}" ;;
  *) echo "Usage : $0 job5|job6|producteur [intervalle_ms] [nb_evenements]" ;;
esac
