import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.graphframes.GraphFrame

object TennisD {

  // Q4 : sous-graphe d'un tournoi pour une année (filtre sur les arêtes)
  def sousGrapheTournoi(graphe: GraphFrame, tournoi: String, annee: Int): GraphFrame =
    graphe.filterEdges(s"tourn_name = '$tournoi' and year = $annee")
      .dropIsolatedVertices()

  // Q5 : les groupes = composantes connexes des matchs de poule ("Round Robin")
  // (les joueurs de deux groupes différents ne se rencontrent pas en poule)
  def groupes(finale: GraphFrame): DataFrame = {
    val poules = finale.filterEdges("round = 'Round Robin'").dropIsolatedVertices()
    poules.connectedComponents.run()
      .select(col("id"), col("name"), col("component"))
      .withColumn("groupe", dense_rank().over(Window.orderBy("component")))
  }

  // Q6 : nombre de victoires de chaque joueur en poule, puis les 2 premiers par groupe
  def qualifies(finale: GraphFrame, grp: DataFrame): DataFrame = {
    val victoires = finale.filterEdges("round = 'Round Robin'").outDegrees
      .withColumnRenamed("outDegree", "victoires")
    val parGroupe = Window.partitionBy("groupe").orderBy(desc("victoires"))
    grp.join(victoires, Seq("id"), "left")
      .na.fill(0, Seq("victoires"))
      .withColumn("rang", row_number().over(parGroupe))
      .filter(col("rang") <= 2)
      .select("groupe", "name", "victoires")
      .orderBy("groupe", "rang")
  }

  // Q7 : sous-graphe des tournois Grand Slam, Masters 1000 et ATP 500
  def sousGrapheGrandsTournois(spark: SparkSession, graphe: GraphFrame): GraphFrame = {
    val tournois = TennisC.lire(spark, "tournaments_2020-2022.csv").select(
      col("tourn_id"),
      col("tourn_start_year").cast("int").alias("year"),
      col("tourn_type"))
    val types = Seq("Grand Slam", "Masters 1000", "ATP 500")

    // on ajoute le type du tournoi à chaque match, puis on garde les 3 types
    val aretes = graphe.edges
      .join(tournois, Seq("tourn_id", "year"))
      .filter(col("tourn_type").isin(types: _*))
    GraphFrame(graphe.vertices, aretes).dropIsolatedVertices()
  }

  // Q8 : matchs de 2020 du tableau principal (les tours de qualification sont exclus,
  // sinon un qualifié qui gagne 3 matchs de qualif. dépasse un joueur du tableau final)
  def tableauPrincipal2020(grands: GraphFrame): GraphFrame =
    grands.filterEdges("year = 2020 and round not like '%Qualifying%'").dropIsolatedVertices()

  // Q8 (1re alternative) : nombre de victoires (degré sortant) en 2020
  def top10Victoires(grands: GraphFrame): DataFrame = {
    val g2020 = tableauPrincipal2020(grands)
    g2020.outDegrees
      .join(g2020.vertices, "id")
      .select(col("name"), col("country"), col("outDegree").alias("victoires"))
      .orderBy(desc("victoires"), col("name"))
      .limit(10)
  }

  // Q8 (2e alternative) : PageRank sur le graphe inversé (perdant -> vainqueur),
  // comme en I.1 Q13 : battre un joueur important rapporte plus qu'une victoire "facile"
  def top10PageRank(grands: GraphFrame): DataFrame = {
    val g2020 = tableauPrincipal2020(grands)
    val inverse = GraphFrame(g2020.vertices,
      g2020.edges.select(col("dst").alias("src"), col("src").alias("dst")))
    inverse.pageRank.resetProbability(0.15).maxIter(10).run()
      .vertices
      .select(col("name"), col("country"), round(col("pagerank"), 4).alias("pagerank"))
      .orderBy(desc("pagerank"))
      .limit(10)
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.appName("TennisD").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    // connectedComponents de GraphFrames exige un répertoire de checkpoint
    spark.sparkContext.setCheckpointDir("sortie/checkpoint_tennis")

    // Q1-Q2 : graphe du membre C
    val graphe = TennisC.construireGraphe(spark)

    println("=== Q4 : sous-graphe nitto-atp-finals 2020 ===")
    val finale = sousGrapheTournoi(graphe, "nitto-atp-finals", 2020).cache()
    println(s"Joueurs : ${finale.vertices.count()}, matchs : ${finale.edges.count()}")
    finale.vertices.show(false)
    finale.find("(w)-[m]->(l)")
      .select(col("m.round").alias("round"), col("w.name").alias("Winner"),
        col("l.name").alias("Loser"), col("m.match_score").alias("match_score"))
      .orderBy(desc("round")).show(false)

    println("=== Q5 : les deux groupes ===")
    val grp = groupes(finale).cache()
    grp.groupBy("groupe")
      .agg(count("*").alias("nb_joueurs"), concat_ws(", ", sort_array(collect_list("name"))).alias("joueurs"))
      .orderBy("groupe").show(false)

    println("=== Q6 : les deux qualifiés de chaque groupe ===")
    qualifies(finale, grp).show(false)

    println("=== Q7 : sous-graphe Grand Slam / Masters 1000 / ATP 500 ===")
    val grands = sousGrapheGrandsTournois(spark, graphe).cache()
    println(s"Joueurs : ${grands.vertices.count()}, matchs : ${grands.edges.count()}")
    grands.edges.groupBy("year", "tourn_type").agg(count("*").alias("matchs"),
      countDistinct("tourn_id").alias("tournois")).orderBy("year", "tourn_type").show()

    println("=== Q8 (alternative 1) : top 10 en 2020 par nombre de victoires ===")
    top10Victoires(grands).show(false)

    println("=== Q8 (alternative 2) : top 10 en 2020 par PageRank (graphe inversé) ===")
    top10PageRank(grands).show(false)

    spark.stop()
  }
}
