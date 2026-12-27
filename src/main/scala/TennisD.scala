import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.graphframes.GraphFrame

object TennisD {

  // Q4 : sous-graphe du tournoi nitto-atp-finals de l'année 2020
  def sub_graph_finals(spark: SparkSession, graph: GraphFrame): GraphFrame = {
    import spark.implicits._
    val subgraph = graph.filterEdges("tourn_name = 'nitto-atp-finals' and year = 2020")
      .dropIsolatedVertices()
    println(s"Joueurs : ${subgraph.vertices.count()}, matchs : ${subgraph.edges.count()}")
    subgraph.vertices.show(false)
    // Lister les matchs du sous-graphe (vainqueur -> perdant)
    subgraph.find("(w)-[m]->(l)")
      .select($"m.round".alias("round"), $"w.name".alias("Winner"),
        $"l.name".alias("Loser"), $"m.match_score".alias("match_score"))
      .sort('round.desc).show(false)
    return subgraph
  }

  // Q5 : les deux groupes du tournoi
  def groupes_finals(spark: SparkSession, subgraph: GraphFrame): DataFrame = {
    spark.sparkContext.setCheckpointDir("sortie/checkpoint_tennis")
    // Garder uniquement les matchs de poule (Round Robin) : un joueur ne rencontre
    // en poule que les joueurs de son groupe, chaque composante connexe est donc un groupe
    val round_robin = subgraph.filterEdges("round = 'Round Robin'").dropIsolatedVertices()
    val result = round_robin.connectedComponents.run()
    result.sort("component").groupBy("component")
      .agg(count("id").alias("nb_joueurs"), collect_list("name").alias("joueurs"))
      .show(false)
    return result
  }

  // Q6 : les deux qualifiés de chaque groupe (selon le nombre de matchs gagnés)
  def qualifies_finals(spark: SparkSession, subgraph: GraphFrame, groupes: DataFrame): Unit = {
    import spark.implicits._
    // Nombre de victoires en poule = degré sortant dans le sous-graphe Round Robin
    val victoires = subgraph.filterEdges("round = 'Round Robin'").outDegrees
    // Un joueur sans victoire n'a pas de degré sortant : on lui donne 0
    val classement = groupes.join(victoires, Seq("id"), "left")
      .withColumn("victoires", coalesce('outDegree, lit(0)))
      .select("component", "name", "victoires")
    // Pour chaque groupe, garder les deux joueurs qui ont le plus de victoires
    classement.select("component").distinct().collect().foreach { groupe =>
      classement.filter('component === groupe.getLong(0))
        .sort('victoires.desc).limit(2).show(false)
    }
  }

  // Q7 : sous-graphe des tournois Grand Slam, Masters 1000 et ATP 500
  def sub_graph_grands_tournois(spark: SparkSession, graph: GraphFrame): GraphFrame = {
    import spark.implicits._
    val tournaments_DF = spark.read.format("csv").option("header", "true")
      .load("datasource/tournaments_2020-2022.csv")
      .select('tourn_id, 'tourn_start_year.cast("int").alias("year"), 'tourn_type)
    // Ajouter le type du tournoi à chaque match (un même tourn_id revient chaque année)
    val edges_extrait = graph.edges.join(tournaments_DF, Seq("tourn_id", "year"))
      .filter('tourn_type.isin("Grand Slam", "Masters 1000", "ATP 500"))
    // Construire le sous-graphe
    val graph_filtered = GraphFrame(graph.vertices, edges_extrait).dropIsolatedVertices()
    println(s"Joueurs : ${graph_filtered.vertices.count()}, matchs : ${graph_filtered.edges.count()}")
    graph_filtered.edges.groupBy("year", "tourn_type")
      .agg(count("*").alias("matchs"), countDistinct("tourn_id").alias("tournois"))
      .sort("year", "tourn_type").show()
    return graph_filtered
  }

  // Q8 : matchs de 2020 du tableau principal (les tours de qualification sont exclus,
  // sinon un qualifié qui gagne 3 matchs de qualification dépasse un joueur du tableau final)
  def graph_2020(graph: GraphFrame): GraphFrame =
    graph.filterEdges("year = 2020 and round not like '%Qualifying%'").dropIsolatedVertices()

  // Q8 (1re alternative) : les 10 joueurs ayant gagné le plus de matchs (degré sortant)
  def top10_victoires(spark: SparkSession, graph: GraphFrame): Unit = {
    import spark.implicits._
    val graph_2020_DF = graph_2020(graph)
    graph_2020_DF.outDegrees.join(graph_2020_DF.vertices, "id")
      .select('name, 'country, 'outDegree.alias("victoires"))
      .sort('victoires.desc, 'name).show(10, false)
  }

  // Q8 (2e alternative) : PageRank sur le graphe inversé, comme l'astuce de la partie I.1 :
  // le perdant pointe vers le vainqueur, battre un joueur important rapporte donc plus
  def top10_pageRank(spark: SparkSession, graph: GraphFrame): Unit = {
    import spark.implicits._
    val graph_2020_DF = graph_2020(graph)
    // Inverser les arêtes : src <-> dst
    val reversed_edges = graph_2020_DF.edges.withColumn("newSrc", col("dst"))
      .withColumn("newDst", col("src")).drop("dst", "src")
      .withColumnRenamed("newSrc", "src").withColumnRenamed("newDst", "dst")
    val reversed_graph = GraphFrame(graph_2020_DF.vertices, reversed_edges)
    val results = reversed_graph.pageRank.resetProbability(0.15).maxIter(10).run()
    results.vertices.select("name", "country", "pagerank").sort('pagerank.desc).show(10, false)
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.appName("TennisD").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    // Graphe des matchs ATP 2020-2022 (Q1-Q2, membre C)
    val graph = TennisC.construireGraphe(spark)

    println("=== Q4 : sous-graphe nitto-atp-finals 2020 ===")
    val finals = sub_graph_finals(spark, graph)
    println("=== Q5 : les deux groupes ===")
    val groupes = groupes_finals(spark, finals)
    println("=== Q6 : les deux qualifies de chaque groupe ===")
    qualifies_finals(spark, finals, groupes)
    println("=== Q7 : sous-graphe Grand Slam / Masters 1000 / ATP 500 ===")
    val grands_tournois = sub_graph_grands_tournois(spark, graph)
    println("=== Q8 (alternative 1) : top 10 en 2020 par nombre de victoires ===")
    top10_victoires(spark, grands_tournois)
    println("=== Q8 (alternative 2) : top 10 en 2020 par PageRank (graphe inverse) ===")
    top10_pageRank(spark, grands_tournois)

    spark.stop()
  }
}
