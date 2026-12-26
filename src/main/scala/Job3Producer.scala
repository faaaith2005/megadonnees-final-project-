import java.util.Properties
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object Job3Producer {

  def main(args: Array[String]): Unit = {
    // Paramètres : args(0) = intervalle entre deux envois en ms, args(1) = nombre d'événements
    val intervalleMs = if (args.length >= 1) args(0).toLong else 200L   // 200 ms = 5 événements par seconde
    val maxEvents = if (args.length >= 2) args(1).toInt else 500

    val spark = SparkSession.builder.appName("Job3Producer").master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    println(s"=== Producteur Kafka (Job 3) : topic network-events, intervalle ${intervalleMs} ms ===")

    // 1. Lire le jeu de test préparé par le Job 1 et retirer la colonne cible : le modèle
    //    ne doit voir que les variables descriptives
    val testDF = spark.read.parquet("sortie/test").drop("label")

    // 2. Mélanger les événements (trafic bénin et attaques) et en garder maxEvents
    //    Chaque message JSON contient event_id, les métadonnées du flux et les 70 variables
    val evenements = testDF.orderBy(rand(42L)).limit(maxEvents)
      .select(col("event_id"), to_json(struct(col("*"))).alias("json"))
      .collect()
    println(s"Evenements a publier : ${evenements.length}")

    // 3. Producteur Kafka : clé et valeur sont des chaînes de caractères
    val props = new Properties()
    props.put("bootstrap.servers", "localhost:9092")
    props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    val producer = new KafkaProducer[String, String](props)

    // 4. Publication progressive : un message toutes les intervalleMs millisecondes
    //    La clé est event_id ; Kafka ajoute à chaque message son instant de publication (timestamp)
    var compteur = 0
    for (ligne <- evenements) {
      producer.send(new ProducerRecord[String, String]("network-events", ligne.getString(0), ligne.getString(1)))
      compteur = compteur + 1
      if (compteur % 25 == 0) println(s"Envoyes : $compteur")
      Thread.sleep(intervalleMs)
    }

    producer.close()
    println(s"Publication terminee : $compteur evenements envoyes sur le topic network-events")
    spark.stop()
  }
}
