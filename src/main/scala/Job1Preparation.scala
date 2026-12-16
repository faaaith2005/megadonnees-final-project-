import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.feature.{OneHotEncoder, StringIndexer, VectorAssembler}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object Job1Preparation {

  // " Flow Bytes/s" devient "flow_bytes_s"
  def normaliser(n: String): String =
    n.trim.toLowerCase.replaceAll("[^0-9a-z]+", "_").replaceAll("^_+|_+$", "")

  def titre(t: String): Unit = println(s"\n========== $t ==========")

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.appName("Job1").master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
      .config("spark.sql.ansi.enabled", "false")  // valeur illisible = null
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    // ---------------------------------------------------------------
    titre("1. Chargement, exploration et structure")
    val brut = spark.read.option("header", "true").csv("datasource/cicids")
    var df = brut.toDF(brut.columns.map(normaliser): _*)
    // "Fwd Header Length" existe deux fois : on en garde une
    val doublons = df.columns.filter(_.startsWith("fwd_header_length"))
    if (doublons.length > 1)
      df = df.drop(doublons.tail: _*).withColumnRenamed(doublons.head, "fwd_header_length")
    println(s"Lignes brutes : ${df.count()}, colonnes : ${df.columns.length}")
    // les lignes entièrement vides n'ont pas de label
    df = df.filter(col("label").isNotNull)
      .withColumn("label", trim(regexp_replace(col("label"), "[^\\x20-\\x7E]+", "-")))
      .cache()
    val total = df.count()
    println(s"Lignes non vides : $total")
    df.printSchema()
    df.show(3, 20, true)

    // ---------------------------------------------------------------
    titre("2. Variables descriptives et variable cible")
    // gardées pour les alertes, jamais utilisées pour apprendre
    val meta = Seq("flow_id", "source_ip", "source_port", "destination_ip", "timestamp")
    val features = df.columns.filterNot(c => meta.contains(c) || c == "label").toSeq
    println("Variable cible : label")
    println(s"Identifiants (exclus de l'apprentissage) : ${meta.mkString(", ")}")
    println(s"Variables descriptives (${features.length}) : ${features.mkString(", ")}")

    // ---------------------------------------------------------------
    titre("3. Distribution des classes et desequilibre")
    val distribution = df.groupBy("label").count()
      .withColumn("pourcentage", round(col("count") * 100 / total, 4))
      .orderBy(desc("count"))
    distribution.show(50, false)
    val classes = distribution.collect()
    println(s"ATTENTION : desequilibre de ${classes.head.getLong(1) / classes.last.getLong(1)} pour 1 " +
      s"(${classes.head.getString(0)} contre ${classes.last.getString(0)})")

    // ---------------------------------------------------------------
    titre("4. Categories d'evenements")
    println(s"${classes.length} categories : 1 normale et ${classes.length - 1} attaques")
    classes.foreach(r => println(s" - ${r.getString(0)}"))

    // ---------------------------------------------------------------
    titre("5. Nettoyage")
    // identifiant unique de chaque événement
    df = df.withColumn("event_id", sha2(concat_ws("|", df.columns.map(col): _*), 256))
    // texte -> nombre : nécessaire pour repérer les valeurs non exploitables
    df = df.select((("event_id" +: meta :+ "label").map(col)) ++
      features.map(c => col(c).cast("double").alias(c)): _*).cache()

    val invalide = features.map(c =>
        col(c).isNull || isnan(col(c)) || abs(col(c)) === Double.PositiveInfinity)
      .reduce(_ || _) || col("flow_duration") < 0
    val avant = df.count()
    df = df.filter(!invalide)
    val apres = df.count()
    println(s"Lignes avec valeurs manquantes, infinies ou impossibles : ${avant - apres}")

    df = df.dropDuplicates(features :+ "label").cache()
    val propres = df.count()
    println(s"Doublons supprimes : ${apres - propres}")
    println(s"Lignes restantes : $propres")
    df.groupBy("label").count().orderBy(desc("count")).show(50, false)

    // ---------------------------------------------------------------
    titre("6. Variables categorielles et numeriques")
    // date : les heures avant 8 h sont l'après-midi
    df = df.withColumn("timestamp", coalesce(
        to_timestamp(col("timestamp"), "d/M/yyyy H:mm:ss"),
        to_timestamp(col("timestamp"), "d/M/yyyy H:mm")))
      .withColumn("timestamp",
        when(hour(col("timestamp")) < 8, col("timestamp") + expr("INTERVAL 12 HOURS"))
          .otherwise(col("timestamp")))

    val indexProtocole = new StringIndexer().setInputCol("protocol").setOutputCol("protocol_index")
    val oneHot = new OneHotEncoder().setInputCol("protocol_index").setOutputCol("protocol_vec")
    val indexLabel = new StringIndexer().setInputCol("label").setOutputCol("label_index")
    val dfEncode = new Pipeline().setStages(Array(indexProtocole, oneHot, indexLabel))
      .fit(df).transform(df)

    println("Categorielle : protocol ; les autres variables descriptives sont numeriques (double)")
    dfEncode.select("protocol", "protocol_index", "protocol_vec")
      .dropDuplicates("protocol").orderBy("protocol_index").show(false)
    dfEncode.select("label", "label_index")
      .dropDuplicates("label").orderBy("label_index").show(50, false)

    // ---------------------------------------------------------------
    titre("7. Preparation pour l'apprentissage")
    // une colonne toujours égale à la même valeur n'apprend rien
    val bornes = df.select(features.flatMap(c => Seq(min(c), max(c))): _*).first()
    val constantes = features.zipWithIndex.collect {
      case (c, i) if bornes.getDouble(2 * i) == bornes.getDouble(2 * i + 1) => c
    }
    val retenues = features.filterNot(constantes.contains)
    println(s"Colonnes constantes supprimees : ${constantes.mkString(", ")}")
    println(s"Variables retenues : ${retenues.length}")

    // MLlib attend toutes les variables réunies dans un seul vecteur
    val assembleur = new VectorAssembler()
      .setInputCols((retenues.filterNot(_ == "protocol") :+ "protocol_vec").toArray)
      .setOutputCol("features")
    assembleur.transform(dfEncode).select("features", "label_index").show(3, 80)

    // ---------------------------------------------------------------
    titre("8. Separation entrainement / test")
    // 80/20 classe par classe, pour que chaque attaque soit dans les deux
    val parties = classes.map(r =>
      df.filter(col("label") === r.getString(0)).randomSplit(Array(0.8, 0.2), 42L))
    val train = parties.map(_(0)).reduce(_ union _).drop(constantes: _*).cache()
    val test = parties.map(_(1)).reduce(_ union _).drop(constantes: _*)

    train.write.mode("overwrite").parquet("sortie/train")
    test.write.mode("overwrite").parquet("sortie/test")
    java.nio.file.Files.write(java.nio.file.Paths.get("sortie/features.txt"),
      retenues.mkString("\n").getBytes("UTF-8"))
    println(s"Train : ${train.count()}, Test : ${test.count()}")

    spark.stop()
  }
}
