import org.apache.spark.sql.{DataFrame, SparkSession}

object AirbnbC {

  // Q5 et Q6 : fonction réutilisable par le membre D
  // renvoie (train, test, apprentissage, validation)
  def decouper(donnees: DataFrame): (DataFrame, DataFrame, DataFrame, DataFrame) = {
    // Q5 : 80 % entraînement, 20 % test
    val Array(train, test) = donnees.randomSplit(Array(0.8, 0.2), 42)
    // Q6 : la validation est prise dans l'entraînement, jamais dans le test
    val Array(apprentissage, validation) = train.randomSplit(Array(0.8, 0.2), 42)
    (train, test, apprentissage, validation)
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.appName("AirbnbC").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    // nettoyage (Q2) : fonction de B
    val propre = AirbnbB.preparerDonnees(spark).cache()

    val (train, test, apprentissage, validation) = decouper(propre)

    println(s"Total         : ${propre.count()}")
    println(s"Train (80 %)  : ${train.count()}")
    println(s"Test (20 %)   : ${test.count()}")
    println(s"  dont apprentissage : ${apprentissage.count()}")
    println(s"  dont validation    : ${validation.count()}")

    spark.stop()
  }
}