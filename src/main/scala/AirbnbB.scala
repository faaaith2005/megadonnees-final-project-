import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.feature.{Imputer, OneHotEncoder, StringIndexer, VectorAssembler}
import org.apache.spark.ml.regression.RandomForestRegressor

object AirbnbB {

  /**
   * Méthode réutilisable par les membres B, C et D :
   * charge et nettoie les données exactement comme dans AirbnbA (Q2).
   */
  def preparerDonnees(spark: SparkSession, cheminCsv: String = "datasource/airbnb-data.csv"): DataFrame = {
    val df = spark.read
      .option("header", "true")
      .option("multiLine", "true")
      .option("escape", "\"")
      .csv(cheminCsv)

    df.withColumn("id", concat_ws("_", col("host_id"), col("id")))
      .withColumn("number_of_reviews", col("number_of_reviews").cast("int"))
      .withColumn("reviews_per_month", col("reviews_per_month").cast("double"))
      .withColumn("price", col("price").cast("double"))
      .withColumn("latitude", col("latitude").cast("double"))
      .withColumn("longitude", col("longitude").cast("double"))
      .withColumn("minimum_nights", col("minimum_nights").cast("int"))
      .withColumn("calculated_host_listings_count", col("calculated_host_listings_count").cast("int"))
      .withColumn("availability_365", col("availability_365").cast("int"))
      .drop("host_id", "neighbourhood_group")
      .na.drop(Seq("neighbourhood", "room_type"))
      .filter(col("price") > 0 && col("minimum_nights") <= 365)
  }

  /**
   * Q3 & Q4 : Construction du Pipeline complet (Transformateurs + Estimateurs + RandomForestRegressor).
   * Réutilisable directement par les membres C et D pour le split 80/20 et la Cross-Validation.
   */
  def construirePipeline(): Pipeline = {
    // 1. Estimateur pour convertir les catégories en index (StringIndexer)
    val categoricalCols = Array("neighbourhood", "room_type")
    val indexedCols = categoricalCols.map(_ + "_index")

    val indexer = new StringIndexer()
      .setInputCols(categoricalCols)
      .setOutputCols(indexedCols)
      .setHandleInvalid("keep") // Évite les erreurs si un quartier rare n'est vu qu'en test/validation

    // 2. Estimateur qui remplit les valeurs nulles par la moyenne de la colonne (Imputer)
    // Note : reviews_per_month (et éventuellement d'autres numériques) contient des valeurs nulles
    val numericCols = Array(
      "latitude",
      "longitude",
      "minimum_nights",
      "number_of_reviews",
      "reviews_per_month",
      "calculated_host_listings_count",
      "availability_365"
    )
    val imputedCols = numericCols.map(_ + "_imputed")

    val imputer = new Imputer()
      .setInputCols(numericCols)
      .setOutputCols(imputedCols)
      .setStrategy("mean")

    // 3. Encodeur sur les colonnes indexées (OneHotEncoder)
    val encodedCols = categoricalCols.map(_ + "_vec")

    val encoder = new OneHotEncoder()
      .setInputCols(indexedCols)
      .setOutputCols(encodedCols)

    // 4. Assemblage des colonnes comme "features" (VectorAssembler)
    val featureCols = imputedCols ++ encodedCols

    val assembler = new VectorAssembler()
      .setInputCols(featureCols)
      .setOutputCol("features")

    // 5. Algorithme de Machine Learning choisi : RandomForestRegressor
    // La colonne cible ("price") est définie comme labelCol
    val rf = new RandomForestRegressor()
      .setLabelCol("price")
      .setFeaturesCol("features")
      .setPredictionCol("prediction")
      .setSeed(42)

    // Q4 : Création du Pipeline comportant toutes ces étapes dans l'ordre
    new Pipeline().setStages(Array(indexer, imputer, encoder, assembler, rf))
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder
      .appName("AirbnbB")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    // Chargement des données préparées
    val propre = preparerDonnees(spark)
    println(s"Nombre d'annonces propres prêtes pour le pipeline : ${propre.count()}")

    // Construction du pipeline (Q3 & Q4)
    val pipeline = construirePipeline()
    println("=== Étapes du Pipeline MLlib ===")
    pipeline.getStages.zipWithIndex.foreach { case (stage, idx) =>
      println(s"Étape ${idx + 1} : ${stage.getClass.getSimpleName} (uid: ${stage.uid})")
    }

    // Test de vérification du pipeline sur un petit échantillon (pour valider que tout s'enchaîne sans erreur)
    val modeleTest = pipeline.fit(propre)
    val apercuTransformations = modeleTest.transform(propre)

    println("=== Vérification du schéma après exécution du Pipeline ===")
    apercuTransformations.select("id", "neighbourhood", "room_type", "price", "features", "prediction").show(5)

    spark.stop()
  }
}