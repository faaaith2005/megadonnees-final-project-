import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.types._

object Job5Alertes {

  // Répertoire HDFS des alertes et des checkpoints (modifiable avec la variable IDS_BASE)
  val BASE = sys.env.getOrElse("IDS_BASE", "hdfs://localhost:9000/user/ids")
  // Durée du micro-batch (paramètre expérimental, modifiable avec la variable TRIGGER)
  val TRIGGER = sys.env.getOrElse("TRIGGER", "5 seconds")

  // Mêmes variables que l'entraînement (Job1 et Job2), lues dans features.txt
  def variables(spark: SparkSession): List[String] =
    spark.sparkContext.textFile("modele_final/features.txt").collect().toList

  // Lecture du topic network-events et désérialisation JSON (même schéma que le Job 4)
  def fromKafka(spark: SparkSession): DataFrame = {
    import spark.implicits._
    val eventSchema = StructType(Array(
        StructField("event_id", StringType), StructField("flow_id", StringType),
        StructField("source_ip", StringType), StructField("source_port", StringType),
        StructField("destination_ip", StringType), StructField("timestamp", TimestampType)) ++
      variables(spark).map(v => StructField(v, DoubleType)))

    val kafkaDF = spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "network-events")
      .option("startingOffsets", "earliest")
      .load()
    // Le timestamp du message Kafka est l'instant où l'événement a été publié
    val eventsDF = kafkaDF.select('value.cast(StringType).as("json"), 'timestamp.as("recu_a"))
      .withColumn("e", from_json('json, eventSchema))
      .select("recu_a", "e.*")
    return eventsDF
  }

  // Appliquer le modèle sauvegardé (sans le label) sur les événements valides
  def detection(spark: SparkSession, eventsDF: DataFrame): DataFrame = {
    import spark.implicits._
    val model = PipelineModel.load("modele_final/modele")
    // Un événement est valide si l'identifiant, le timestamp et toutes les variables sont présents
    var valide = 'event_id.isNotNull && 'timestamp.isNotNull
    for (v <- variables(spark))
      valide = valide && col(v).isNotNull && !isnan(col(v))
    // Confiance : la plus grande des probabilités données par la forêt pour les 15 classes
    // (vector_to_array transforme le vecteur "probability" en tableau, array_max en prend le maximum)
    val predictionsDF = model.transform(eventsDF.filter(valide))
      .withColumn("confiance", round(array_max(vector_to_array('probability)), 4))
      .withColumn("statut", when('predicted_label === "BENIGN", "normal").otherwise("suspect"))
    return predictionsDF
  }

  // Les informations à conserver pour chaque alerte
  def alertes(spark: SparkSession, predictionsDF: DataFrame): DataFrame = {
    import spark.implicits._
    val alertsDF = predictionsDF.filter('statut === "suspect")
      .select('event_id, 'timestamp, 'source_ip, 'destination_ip,
        'protocol.cast(IntegerType).as("protocol"),
        'predicted_label.as("type_intrusion"), 'confiance, 'recu_a,
        to_date('timestamp).as("date"))
    return alertsDF
  }

  // Publication des alertes dans le topic intrusion-alerts : clé = event_id, valeur = JSON
  def alertsToKafkaSink(spark: SparkSession, alertsDF: DataFrame): StreamingQuery = {
    import spark.implicits._
    val alertsSinkDF = alertsDF.select('event_id.as("key"),
      to_json(struct('event_id, 'timestamp, 'source_ip, 'destination_ip, 'protocol,
        'type_intrusion, 'confiance, 'recu_a)).as("value"))
    val alertsSQ = alertsSinkDF.writeStream.format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("topic", "intrusion-alerts")
      .outputMode("append")
      .option("checkpointLocation", s"$BASE/checkpoints/alertes_kafka")
      .trigger(Trigger.ProcessingTime(TRIGGER))
      .start()
    return alertsSQ
  }

  // Conservation des alertes dans HDFS : fichiers parquet rangés par date (date=yyyy-MM-dd)
  def alertsToFileSink(spark: SparkSession, alertsDF: DataFrame): StreamingQuery = {
    val alertsSQ = alertsDF.writeStream.outputMode("append").format("parquet")
      .partitionBy("date")
      .option("path", s"$BASE/alerts")
      .option("checkpointLocation", s"$BASE/checkpoints/alertes_hdfs")
      .trigger(Trigger.ProcessingTime(TRIGGER))
      .start()
    return alertsSQ
  }

  // Affichage des alertes dans la console (preuve de fonctionnement)
  def alertsToConsoleSink(spark: SparkSession, alertsDF: DataFrame): StreamingQuery = {
    val alertsSQ = alertsDF.writeStream.outputMode("append")
      .format("console").option("truncate", false).option("numRows", 50)
      .trigger(Trigger.ProcessingTime(TRIGGER))
      .start()
    return alertsSQ
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.appName("Job5").master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      // un seul DataNode : 1 copie de chaque bloc HDFS
      .config("spark.hadoop.dfs.replication", "1")
      .config("spark.sql.shuffle.partitions", "3")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    val eventsDF = fromKafka(spark)
    eventsDF.printSchema()
    val alertsDF = alertes(spark, detection(spark, eventsDF))
    alertsDF.printSchema()

    val kafkaSQ = alertsToKafkaSink(spark, alertsDF)
    val fileSQ = alertsToFileSink(spark, alertsDF)
    val consoleSQ = alertsToConsoleSink(spark, alertsDF)
    println(s"Job5 demarre (trigger : $TRIGGER) -> topic intrusion-alerts et $BASE/alerts")
    // Les trois requêtes tournent en parallèle ; on attend la fin de la première
    kafkaSQ.awaitTermination()
  }
}
