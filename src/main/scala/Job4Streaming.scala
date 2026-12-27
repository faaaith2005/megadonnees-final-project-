import org.apache.spark.ml.PipelineModel
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types._

object Job4Streaming {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.appName("Job4").master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "3")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    // durée du micro-batch, modifiable avec la variable d'environnement TRIGGER
    val duree = sys.env.getOrElse("TRIGGER", "5 seconds")

    // mêmes variables et même modèle que l'entraînement (Job1 et Job2)
    val variables = spark.sparkContext.textFile("modele_final/features.txt").collect().toList
    val modele = PipelineModel.load("modele_final/modele")

    // schéma des messages JSON : identifiants en texte, timestamp, et les 70 variables en double
    val schema = StructType(Array(
        StructField("event_id", StringType), StructField("flow_id", StringType),
        StructField("source_ip", StringType), StructField("source_port", StringType),
        StructField("destination_ip", StringType), StructField("timestamp", TimestampType)) ++
      variables.map(v => StructField(v, DoubleType)))

    // lecture de Kafka et désérialisation JSON
    val evenements = spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "network-events")
      .option("startingOffsets", "earliest")
      .load()
      .select(col("value").cast("string").alias("brut"))
      .withColumn("e", from_json(col("brut"), schema))
      .select("brut", "e.*")

    // un événement est valide si l'identifiant, le timestamp et toutes les variables sont présents
    var valide = col("event_id").isNotNull && col("timestamp").isNotNull
    for (v <- variables)
      valide = valide && col(v).isNotNull && !isnan(col(v))

    // événements valides : prédiction du modèle, statut normal ou suspect
    val resultats = modele.transform(evenements.filter(valide)).select(
      col("event_id"), col("timestamp"), col("source_ip"), col("destination_ip"),
      col("protocol"), col("predicted_label"),
      when(col("predicted_label") === "BENIGN", "normal").otherwise("suspect").alias("statut"))

    // événements invalides : ils sont affichés à part et ne passent pas dans le modèle
    val invalides = evenements.filter(!valide).select(substring(col("brut"), 1, 100).alias("message"))

    // le temps de traitement de chaque micro-batch se lit dans l'onglet Structured Streaming de l'interface Spark
    val requete = resultats.writeStream.outputMode("append").format("console")
      .option("truncate", false).option("numRows", 20)
      .trigger(Trigger.ProcessingTime(duree))
      .option("checkpointLocation", "sortie/checkpoint_job4_resultats")
      .start()
    invalides.writeStream.outputMode("append").format("console")
      .option("truncate", false)
      .trigger(Trigger.ProcessingTime(duree))
      .option("checkpointLocation", "sortie/checkpoint_job4_invalides")
      .start()

    println(s"Job4 demarre (trigger : $duree). Ctrl+C pour arreter.")
    requete.awaitTermination()
  }
}
