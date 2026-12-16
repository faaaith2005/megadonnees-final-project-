import java.time.Instant
import java.util.Properties
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.serialization.StringSerializer
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object Job3Producer {

  def main(args: Array[String]): Unit = {
    // Paramètres configurables via arguments (ex: args(0) = intervalle en ms, args(1) = nombre max d'événements)
    val intervalleMs: Long = if (args.length >= 1) args(0).toLong else 200L      // 200 ms = 5 événements/sec
    val maxEvents: Int     = if (args.length >= 2) args(1).toInt  else 500       // 500 événements par défaut (-1 pour tout)
    val bootstrapServers   = if (args.length >= 3) args(2)        else "localhost:9092"
    val topicName          = "network-events"

    val spark = SparkSession.builder
      .appName("Job3Producer")
      .master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    println(s"=== Démarrage du Producteur Kafka (Job 3) ===")
    println(s"Broker : $bootstrapServers | Topic : $topicName | Intervalle : ${intervalleMs}ms")

    // 1. Lecture du dataset de test préparé par Job1Preparation
    val testDf = spark.read.parquet("sortie/test")

    // IMPORTANT : on retire la colonne cible 'label' avant l'envoi en streaming
    // On conserve 'event_id' (identifiant stable créé dans Job1), les métadonnées (IPs, ports, timestamp)
    // et toutes les variables descriptives attendues par le PipelineModel sauvegardé dans sortie/modele.
    val sansLabel = testDf.drop("label")

    // Mélange aléatoire (orderBy(rand(42))) pour simuler un trafic réaliste mêlant trafic bénin et attaques
    val echantillon = {
      val melange = sansLabel.orderBy(rand(42L))
      if (maxEvents > 0) melange.limit(maxEvents) else melange
    }

    // Conversion de chaque ligne en chaîne JSON (avec event_id comme clé Kafka pour le partitionnement)
    val evenements = echantillon
      .withColumn("published_at", current_timestamp())
      .select(
        col("event_id"),
        to_json(struct(col("*"))).alias("json_payload")
      )
      .collect()

    println(s"Nombre d'événements prêts à être publiés : ${evenements.length}")

    // 2. Configuration du producteur Kafka
    val props = new Properties()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.ACKS_CONFIG, "1")

    val producer = new KafkaProducer[String, String](props)

    // 3. Publication progressive respectant l'intervalle configurable
    var compteur = 0
    try {
      for (row <- evenements) {
        val eventId = row.getString(0)
        val payload = row.getString(1)

        // Utilisation de eventId comme clé du message Kafka
        val record = new ProducerRecord[String, String](topicName, eventId, payload)
        producer.send(record)
        compteur += 1

        if (compteur % 25 == 0 || compteur == 1) {
          println(s"[${Instant.now()}] Envoyé #$compteur | event_id=${eventId.take(12)}... | taille=${payload.length} octets")
        }

        if (intervalleMs > 0) {
          Thread.sleep(intervalleMs)
        }
      }
      producer.flush()
      println(s"\nPublication terminée : $compteur événements envoyés sur le topic '$topicName'.")
    } finally {
      producer.close()
      spark.stop()
    }
  }
}