import org.apache.spark.sql.SparkSession
import org.apache.spark.graphx._

object TennisB {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.appName("TennisB").master("local[*]").getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")

    // Reprise exacte des sommets et arêtes définis dans TennisA
    val players = sc.parallelize(Seq(
      (1L, Player("Novak Djokovic", "SRB")), (3L, Player("Roger Federer", "SUI")),
      (5L, Player("Tomas Berdych", "CZE")), (7L, Player("Kei Nishikori", "JPN")),
      (11L, Player("Andy Murray", "GBR")), (15L, Player("Stan Wawrinka", "SUI")),
      (17L, Player("Rafael Nadal", "ESP")), (19L, Player("David Ferrer", "ESP"))
    ))

    def m(a: Long, b: Long, t: String, p: Int) = Edge(a, b, Match(t, p, 1))
    val matches = sc.parallelize(Seq(
      m(1,5,"G1",1), m(1,7,"G1",1), m(3,1,"G1",1), m(3,5,"G1",1), m(3,7,"G1",1), m(7,5,"G1",1),
      m(11,19,"G2",1), m(15,11,"G2",1), m(15,19,"G2",1), m(17,11,"G2",1), m(17,15,"G2",1), m(17,19,"G2",1),
      m(3,15,"S",5), m(1,17,"S",5), m(1,3,"F",11)
    ))

    val graph = Graph(players, matches)

    // =========================================================================
    // Q9. Joueurs qui se sont affrontés plus d'une fois dans ce tournoi
    // Format demandé : Joueur_A et Joueur_B ont joué X fois.
    // =========================================================================
    println("=== Q9 : Confrontations multiples ===")
    val confrontations = graph.triplets
      .map { t =>
        // On trie la paire de noms pour regrouper les matchs peu importe le vainqueur (ex: Djokovic vs Federer en G1 et en F)
        val pair = if (t.srcAttr.name < t.dstAttr.name) (t.srcAttr.name, t.dstAttr.name) else (t.dstAttr.name, t.srcAttr.name)
        (pair, t.attr.head2HeadCount)
      }
      .reduceByKey(_ + _)
      .filter(_._2 > 1)
      .collect()

    confrontations.foreach { case ((joueurA, joueurB), count) =>
      println(s"$joueurA et $joueurB ont joué $count fois.")
    }

    // =========================================================================
    // Q10. Joueurs avec >= 1 victoire, >= 1 défaite, et les deux
    // =========================================================================
    println("\n=== Q10 : Victoires et défaites ===")
    val outDeg = graph.outDegrees // Nombre de victoires (arêtes sortantes)
    val inDeg = graph.inDegrees   // Nombre de défaites (arêtes entrantes)

    // Joueurs ayant gagné au moins un match
    val auMoinsUneVictoire = graph.vertices.join(outDeg).map { case (_, (player, _)) => player.name }.collect()
    println("Joueurs ayant gagné au moins un match : " + auMoinsUneVictoire.mkString(", "))

    // Joueurs ayant perdu au moins un match
    val auMoinsUneDefaite = graph.vertices.join(inDeg).map { case (_, (player, _)) => player.name }.collect()
    println("Joueurs ayant perdu au moins un match : " + auMoinsUneDefaite.mkString(", "))

    // Joueurs ayant gagné au moins un match ET perdu au moins un match
    val victoireEtDefaite = graph.vertices.join(outDeg).join(inDeg).map { case (_, ((player, _), _)) => player.name }.collect()
    println("Joueurs ayant gagné ET perdu au moins un match : " + victoireEtDefaite.mkString(", "))

    // =========================================================================
    // Q11. Joueurs qui n'ont aucune victoire (outDegree absent / égal à 0)
    // =========================================================================
    println("\n=== Q11 : Joueurs sans aucune victoire ===")
    val aucuneVictoire = graph.vertices
      .leftOuterJoin(outDeg)
      .filter { case (_, (_, winsOpt)) => winsOpt.isEmpty }
      .map { case (_, (player, _)) => player.name }
      .collect()
    println(aucuneVictoire.mkString(", "))

    // =========================================================================
    // Q12. Joueurs qui n'ont subi aucune défaite (inDegree absent / égal à 0)
    // =========================================================================
    println("\n=== Q12 : Joueurs sans aucune défaite ===")
    val aucuneDefaite = graph.vertices
      .leftOuterJoin(inDeg)
      .filter { case (_, (_, lossesOpt)) => lossesOpt.isEmpty }
      .map { case (_, (player, _)) => player.name }
      .collect()
    println(if (aucuneDefaite.isEmpty) "Aucun joueur" else aucuneDefaite.mkString(", "))

    // =========================================================================
    // Q13. Top 3 des joueurs les plus importants avec PageRank sur le graphe inversé
    // =========================================================================
    println("\n=== Q13 : Top 3 des joueurs les plus importants (PageRank) ===")
    // Astuce du sujet : inverser le graphe pour que le vainqueur devienne destination (reçoive l'importance du perdant)
    val reversedGraph = graph.reverse

    // Exécution de PageRank (tolérance 0.0001)
    val ranks = reversedGraph.pageRank(0.0001).vertices

    // Jointure avec les infos des joueurs et tri décroissant
    val top3PageRank = graph.vertices
      .join(ranks)
      .map { case (id, (player, rank)) => (id, player.name, player.country, rank) }
      .sortBy(_._4, ascending = false)
      .take(3)

    top3PageRank.zipWithIndex.foreach { case ((id, name, country, rank), idx) =>
      println(f"${idx + 1}. $name ($country) [ID: $id] - Score PageRank : $rank%.4f")
    }

    // Comparaison avec le nombre de matchs gagnés (pour la remarque demandée)
    println("\n--- Comparaison avec le nombre de victoires ---")
    val victoiresParJoueur = graph.vertices
      .leftOuterJoin(outDeg)
      .map { case (_, (player, winsOpt)) => (player.name, winsOpt.getOrElse(0)) }
      .sortBy(_._2, ascending = false)
      .collect()
    victoiresParJoueur.foreach { case (name, wins) => println(s"$name : $wins victoire(s)") }

    spark.stop()
  }
}