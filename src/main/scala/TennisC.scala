import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.graphframes.GraphFrame

object TennisC {

  def lire(spark: SparkSession, fichier: String): DataFrame =
    spark.read.option("header", "true").option("escape", "\"").csv(s"datasource/$fichier")

  // Q1 : joueurs (sommets), GraphFrames exige la colonne "id"
  def joueurs(spark: SparkSession): DataFrame =
    lire(spark, "player_overviews.csv").select(
      col("player_id").alias("id"),
      concat_ws(" ", col("first_name"), col("last_name")).alias("name"),
      col("flag_code").alias("country"),
      to_date(col("birthdate"), "yyyy.MM.dd").alias("birthdate")
    ).dropDuplicates("id")

  // Q1 : matchs (arêtes), GraphFrames exige les colonnes "src" et "dst"
  def matchs(spark: SparkSession): DataFrame =
    lire(spark, "match_scores_2020-2022.csv").select(
      col("winner_id").alias("src"),
      col("loser_id").alias("dst"),
      col("tourn_id"),
      col("tourn_name"),
      to_date(col("tourn_start_date"), "yyyy.MM.dd").alias("tourn_start_date"),
      col("tourn_start_year").cast("int").alias("year"),
      col("tourn_round").alias("round"),
      col("tourn_round_order").cast("int").alias("round_order"),
      col("match_score"),
      col("match_id")
    )

  // Q2 : le graphe (réutilisable par le membre D)
  // Q2 : le graphe, en gardant aussi les joueurs absents du fichier des joueurs
  def construireGraphe(spark: SparkSession): GraphFrame = {
    val aretes = matchs(spark)
    val connus = joueurs(spark)

    val ids = aretes.select(col("src").alias("id"))
      .union(aretes.select(col("dst").alias("id")))
      .distinct()

    val absents = ids.join(connus, Seq("id"), "left_anti")
    println(s"Joueurs absents de player_overviews : ${absents.count()}")
    absents.show(50, false)

    val ajoutes = absents.select(
      col("id"),
      concat(lit("Inconnu ("), col("id"), lit(")")).alias("name"),
      lit(null).cast("string").alias("country"),
      lit(null).cast("date").alias("birthdate"))

    GraphFrame(connus.union(ajoutes), aretes)
  }

  // Q3 : résultats d'un tournoi pour une année
  def afficherTournoi(graphe: GraphFrame, tournoi: String, annee: Int): Unit = {
    println(s"=== $tournoi $annee ===")
    graphe.find("(w)-[m]->(l)")
      .filter(col("m.tourn_name") === tournoi && col("m.year") === annee)
      .select(
        col("m.year").alias("year"),
        col("m.round").alias("round"),
        col("m.round_order").alias("round_order"),
        col("w.name").alias("Winner"),
        col("l.name").alias("Loser"),
        col("m.match_score").alias("match_score"))
      .orderBy("round_order")
      .show(200, false)
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.appName("TennisC").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val graphe = construireGraphe(spark)
    graphe.vertices.printSchema()
    graphe.edges.printSchema()
    println(s"Joueurs : ${graphe.vertices.count()}, matchs : ${graphe.edges.count()}")

    afficherTournoi(graphe, "doha", 2020)
    spark.stop()
  }
}