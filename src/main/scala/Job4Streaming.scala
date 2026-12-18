import java.nio.file.{Files, Paths}
import scala.collection.JavaConverters._
import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.sql.{DataFrame, SparkSession}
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
    val variables = Files.readAllLines(Paths.get("modele_final/features.txt"))
      .asScala.map(_.trim).filter(_.nonEmpty).toList
    val modele = PipelineModel.load("modele_final/modele")

    val schema = StructType(
      Seq("event_id", "flow_id", "source_ip", "source_port", "destination_ip")
        .map(StructField(_, StringType)) ++
        Seq("timestamp", "published_at").map(StructField(_, TimestampType)) ++
        variables.map(StructField(_, DoubleType)))

    // lecture de Kafka et désérialisation JSON
    val evenements = spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "network-events")
      .option("startingOffsets", "earliest")
      .load()
      .select(col("value").cast("string").alias("brut"))
      .withColumn("e", from_json(col("brut"), schema))
      .select("brut", "e.*")

    // valide : identifiant, timestamp et toutes les variables présents
    val valide = col("event_id").isNotNull && col("timestamp").isNotNull &&
      variables.map(v => col(v).isNotNull && !isnan(col(v))).reduce(_ && _)

    val traiter: (DataFrame, Long) => Unit = (lot, numero) => {
      val debut = System.currentTimeMillis()
      lot.persist()

      val invalides = lot.filter(!valide)
      val resultats = modele.transform(lot.filter(valide)).select(
        col("event_id"), col("timestamp"), col("source_ip"), col("destination_ip"),
        col("protocol"), col("predicted_label"),
        round(array_max(vector_to_array(col("probability"))), 4).alias("confiance"),
        when(col("predicted_label") === "BENIGN", "normal")
          .otherwise("suspect").alias("statut"))

      val total = lot.count()
      val rejetes = invalides.count()

      println(s"\n========== Micro-batch $numero ==========")
      resultats.show(20, false)
      if (rejetes > 0) {
        println("Evenements invalides (ignores par le modele) :")
        invalides.select(substring(col("brut"), 1, 100).alias("message")).show(5, false)
      }
      println(s"Recus : $total, invalides : $rejetes, " +
        s"temps de traitement : ${System.currentTimeMillis() - debut} ms")

      lot.unpersist()
      ()
    }

    val requete = evenements.writeStream
      .foreachBatch(traiter)
      .trigger(Trigger.ProcessingTime(duree))
      .option("checkpointLocation", "sortie/checkpoint_job4")
      .start()

    println(s"Job4 demarre (trigger : $duree). Ctrl+C pour arreter.")
    requete.awaitTermination()
  }
}