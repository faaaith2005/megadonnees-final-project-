import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
object AirbnbA {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.appName("AirbnbA").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val df = spark.read
      .option("header", "true")     // la 1re ligne contient les noms des colonnes
      .option("multiLine", "true")  // un titre peut s'étaler sur plusieurs lignes
      .option("escape", "\"")       // guillemets à l'intérieur d'un texte
      .csv("datasource/airbnb-data.csv")
    println(s"Lignes : ${df.count()}, colonnes : ${df.columns.length}")
    df.printSchema()  // noms et types des colonnes
    df.show(5)        // les 5 premières lignes
    println("=== 1. Valeurs manquantes par colonne ===")
    df.select(df.columns.map(c => sum(col(c).isNull.cast("int")).alias(c)): _*)
      .show(1, 0, true)

    // conversion temporaire des colonnes numériques, pour pouvoir calculer
    val colonnes = Seq("price", "minimum_nights", "number_of_reviews",
      "reviews_per_month", "calculated_host_listings_count", "availability_365")
    val num = df.select(col("room_type") +: col("neighbourhood") +:
      colonnes.map(c => col(c).cast("double").alias(c)): _*)

    println("=== 2. Statistiques (min, max, moyenne) ===")
    num.describe(colonnes: _*).show()

    println("=== 3. Prix : 25 %, mediane, 75 %, 99 % ===")
    println(num.stat.approxQuantile("price", Array(0.25, 0.5, 0.75, 0.99), 0.001).mkString(", "))

    println("=== 4. Prix par type de logement ===")
    num.groupBy("room_type")
      .agg(count("*").alias("annonces"), round(avg("price"), 2).alias("prix_moyen"))
      .orderBy(desc("annonces")).show()

    println("=== 5. Les 10 quartiers avec le plus d'annonces ===")
    num.groupBy("neighbourhood")
      .agg(count("*").alias("annonces"), round(avg("price"), 2).alias("prix_moyen"))
      .orderBy(desc("annonces")).show(10, false)

    println("=== 6. Correlation avec le prix ===")
    for (c <- colonnes.tail)
      println(s"$c : ${num.na.drop(Seq("price", c)).stat.corr("price", c)}")
    println("=== 7. Doublons ===")
    println(s"Lignes en double : ${df.count() - df.dropDuplicates().count()}")
    println(s"Quartiers differents : ${df.select("neighbourhood").distinct().count()}")

    println("=== 8. Repartition des prix ===")
    num.withColumn("tranche",
        when(col("price") < 100, "1) moins de 100")
          .when(col("price") < 200, "2) 100 a 199")
          .when(col("price") < 500, "3) 200 a 499")
          .when(col("price") < 1000, "4) 500 a 999")
          .otherwise("5) 1000 et plus"))
      .groupBy("tranche").count().orderBy("tranche").show(false)

    println("=== 9. Prix median par type de logement ===")
    num.groupBy("room_type")
      .agg(expr("percentile_approx(price, 0.5)").alias("prix_median")).show()
    println("=== Q2 : Preparation ===")
    val propre = df
      // a) concatener host_id et id
      .withColumn("id", concat_ws("_", col("host_id"), col("id")))
      // b) convertir les types demandes
      .withColumn("number_of_reviews", col("number_of_reviews").cast("int"))
      .withColumn("reviews_per_month", col("reviews_per_month").cast("double"))
      .withColumn("price", col("price").cast("double"))
      // c) convertir les autres colonnes numeriques (utile pour le pipeline)
      .withColumn("latitude", col("latitude").cast("double"))
      .withColumn("longitude", col("longitude").cast("double"))
      .withColumn("minimum_nights", col("minimum_nights").cast("int"))
      .withColumn("calculated_host_listings_count", col("calculated_host_listings_count").cast("int"))
      .withColumn("availability_365", col("availability_365").cast("int"))
      // d) supprimer les deux colonnes
      .drop("host_id", "neighbourhood_group")
      // e) supprimer les lignes sans quartier ou sans type de logement
      .na.drop(Seq("neighbourhood", "room_type"))
      // f) ajout propose : retirer les valeurs anormales
      .filter(col("price") > 0 && col("minimum_nights") <= 365)

    propre.printSchema()   // verification du schema
    propre.show(5)
    println(s"Lignes avant : ${df.count()}, apres : ${propre.count()}")
    spark.stop()
  }
}