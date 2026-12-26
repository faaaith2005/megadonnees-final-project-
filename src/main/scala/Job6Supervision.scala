import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}

object Job6Supervision {

  val TRIGGER = sys.env.getOrElse("TRIGGER", "10 seconds")

  // Récepteur memory : le résultat est une table interrogeable avec spark.sql par son queryName
  // Pas de checkpoint : la table memory est perdue à l'arrêt, elle est recalculée depuis le début
  // du topic à chaque lancement (le récepteur memory ne permet pas la reprise d'un checkpoint)
  def toMemorySink(df: DataFrame, name: String, mode: String): StreamingQuery = {
    val SQ = df.writeStream.outputMode(mode).format("memory").queryName(name)
      .trigger(Trigger.ProcessingTime(TRIGGER))
      .start()
    return SQ
  }

  def supervision(spark: SparkSession): Unit = {
    import spark.implicits._
    // Mêmes lecture, désérialisation et classification que le Job 5
    // Le temps de référence est l'instant de publication dans Kafka (recu_a) : les timestamps
    // d'origine (2017) arrivent mélangés et ne sont pas croissants
    val predictionsDF = Job5Alertes.detection(spark, Job5Alertes.fromKafka(spark))
      .select("event_id", "recu_a", "source_ip", "predicted_label", "statut")
    val suspectsDF = predictionsDF.filter('statut === "suspect")

    // 1. Nombre d'événements suspects par fenêtre fixe (tumbling) de 10 secondes, avec watermark :
    //    en mode append, une fenêtre n'est écrite qu'une fois fermée (retard toléré : 10 secondes)
    val suspects10sDF = suspectsDF.withWatermark("recu_a", "10 seconds")
      .groupBy(window('recu_a, "10 seconds")).agg(count("event_id").alias("suspects"))
    toMemorySink(suspects10sDF, "suspects_10s", "append")

    // 2. Évolution du nombre d'alertes : fenêtre glissante (sliding) de 30 s avancée toutes les 10 s
    val evolutionDF = suspectsDF.groupBy(window('recu_a, "30 seconds", "10 seconds"))
      .agg(count("event_id").alias("alertes"))
    toMemorySink(evolutionDF, "evolution_alertes", "complete")

    // 3. Répartition des alertes par catégorie prédite
    val categoriesDF = suspectsDF.groupBy("predicted_label").count()
    toMemorySink(categoriesDF, "alertes_categorie", "complete")

    // 4. Nombre d'événements suspects par adresse IP source
    val ipDF = suspectsDF.groupBy("source_ip").count()
    toMemorySink(ipDF, "suspects_ip", "complete")

    // 5. Comparaison du volume d'événements normaux et suspects (par fenêtre de 10 s)
    val normauxSuspectsDF = predictionsDF.groupBy(window('recu_a, "10 seconds"), 'statut).count()
    toMemorySink(normauxSuspectsDF, "normaux_suspects", "complete")

    // 6. Nombre total d'événements analysés (agrégation globale)
    val totalDF = predictionsDF.groupBy().count()
    toMemorySink(totalDF, "total", "complete")

    // 7. Répartition des intrusions par catégorie dans tout le trafic analysé
    val repartitionDF = predictionsDF.groupBy("statut", "predicted_label").count()
    toMemorySink(repartitionDF, "repartition", "complete")

    println(s"Job6 demarre (trigger : $TRIGGER), 7 requetes vers le recepteur memory")

    // Tableau de bord : interroger les tables toutes les 20 secondes
    while (spark.streams.active.nonEmpty) {
      spark.streams.awaitAnyTermination(20000)
      println(s"\n################ Supervision ${java.time.LocalTime.now()} ################")
      println("=== 1. Suspects par fenetre de 10 s (tumbling + watermark, fenetres fermees) ===")
      spark.sql("select window.start as debut, window.end as fin, suspects from suspects_10s order by debut")
        .show(50, false)
      println("=== 2. Evolution des alertes (sliding 30 s / 10 s) ===")
      spark.sql("select window.start as debut, window.end as fin, alertes from evolution_alertes order by debut")
        .show(50, false)
      println("=== 3. Alertes par categorie predite ===")
      spark.sql("select predicted_label as categorie, count as alertes from alertes_categorie order by alertes desc")
        .show(false)
      println("=== 4. Suspects par adresse IP source (top 10) ===")
      spark.sql("select source_ip, count as suspects from suspects_ip order by suspects desc")
        .show(10, false)
      println("=== 5. Normaux / suspects par fenetre de 10 s ===")
      spark.sql("""select window.start as debut,
                  |  sum(case when statut = 'normal' then count else 0 end) as normaux,
                  |  sum(case when statut = 'suspect' then count else 0 end) as suspects
                  |from normaux_suspects group by window.start order by debut""".stripMargin)
        .show(50, false)
      println("=== 6. Nombre total d'evenements analyses ===")
      spark.sql("select count as total from total").show(false)
      println("=== 7. Repartition des intrusions par categorie (tout le trafic) ===")
      spark.sql("""select statut, predicted_label as categorie, count as evenements,
                  |  round(count * 100 / sum(count) over (), 2) as pourcentage
                  |from repartition order by evenements desc""".stripMargin)
        .show(false)
    }
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.appName("Job6").master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      // un seul DataNode : 1 copie de chaque bloc HDFS
      .config("spark.hadoop.dfs.replication", "1")
      .config("spark.sql.shuffle.partitions", "3")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    supervision(spark)
  }
}
