import org.apache.spark.sql.SparkSession
import org.apache.spark.graphx._

// Informations d'un sommet (joueur)
case class Player(name: String, country: String)
// Informations d'une arête (match)
case class Match(matchType: String, points: Int, head2HeadCount: Int)

object TennisA {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.appName("TennisA").master("local[*]").getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")

    // Sommets : (identifiant, joueur)
    val players = sc.parallelize(Seq(
      (1L, Player("Novak Djokovic", "SRB")), (3L, Player("Roger Federer", "SUI")),
      (5L, Player("Tomas Berdych", "CZE")), (7L, Player("Kei Nishikori", "JPN")),
      (11L, Player("Andy Murray", "GBR")), (15L, Player("Stan Wawrinka", "SUI")),
      (17L, Player("Rafael Nadal", "ESP")), (19L, Player("David Ferrer", "ESP"))))

    // Arêtes : vainqueur -> perdant
    def m(a: Long, b: Long, t: String, p: Int) = Edge(a, b, Match(t, p, 1))
    val matches = sc.parallelize(Seq(
      m(1,5,"G1",1), m(1,7,"G1",1), m(3,1,"G1",1), m(3,5,"G1",1), m(3,7,"G1",1), m(7,5,"G1",1),
      m(11,19,"G2",1), m(15,11,"G2",1), m(15,19,"G2",1), m(17,11,"G2",1), m(17,15,"G2",1), m(17,19,"G2",1),
      m(3,15,"S",5), m(1,17,"S",5), m(1,3,"F",11)))
    val graph = Graph(players, matches)
    def vainqueurs(groupe: String): Array[(String, Int)] =
      graph.triplets
        .filter(t => t.attr.matchType == groupe)
        .map(t => (t.srcAttr.name, t.attr.points))
        .reduceByKey(_ + _)
        .sortBy(x => x._2, ascending = false)
        .collect()
    val gains = graph.triplets.map(t => (t.srcAttr.name, t.attr.points))  // points gagnés
    val zeros = graph.vertices.map(v => (v._2.name, 0))                   // tous les joueurs à 0

    val classement = gains.union(zeros)      // on réunit les deux listes
      .reduceByKey(_ + _)                    // total par joueur
      .sortBy(x => x._2, ascending = false)  // du plus grand au plus petit
      .collect()



    println("=== Q1. Details des matchs ===")
    graph.triplets.collect().foreach(t => println(s"${t.srcAttr} | ${t.dstAttr} | ${t.attr}"))
    println("=== Q2 ===")
    graph.triplets.collect().foreach(t =>
      println(s"${t.srcAttr.name} a battu ${t.dstAttr.name} lors du match ${t.attr.matchType}"))
    println("=== Q3 : Groupe 1 ===")
    vainqueurs("G1").foreach { case (nom, points) => println(s"$nom : $points points") }
    println("=== Q4 : Groupe 2 ===")
    vainqueurs("G2").foreach { case (nom, points) => println(s"$nom : $points points") }
    println("=== Q5 : Demi-finales ===")
    vainqueurs("S").foreach { case (nom, points) => println(s"$nom : $points points") }
    println("=== Q6 : Vainqueur de la finale ===")
    vainqueurs("F").foreach { case (nom, points) => println(s"$nom : $points points") }
    println("=== Q7 : Total des points ===")
    classement.foreach { case (nom, points) => println(s"$nom : $points points") }
    println("=== Q8 : Vainqueur du tournoi ===")
    println(s"${classement.head._1} : ${classement.head._2} points")
    spark.stop()
  }
}