import org.apache.spark.ml.{Pipeline, PipelineModel, PipelineStage}
import org.apache.spark.ml.classification._
import org.apache.spark.ml.feature._
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object Job2Training {

  // part du train utilisée : 0.05 pour un essai rapide, 1.0 pour le modèle final
  val Fraction = 1
  val Seed = 42L
  val rapport = new StringBuilder

  def noter(s: String): Unit = { println(s); rapport.append(s).append("\n") }
  def titre(t: String): Unit = noter(s"\n========== $t ==========")

  // poids plus fort pour les classes rares (racine carrée pour limiter les faux positifs)
  def ponderer(df: DataFrame): DataFrame = {
    val effectifs = df.groupBy("label").count().collect().map(r => r.getString(0) -> r.getLong(1))
    val maximum = effectifs.map(_._2).max.toDouble
    val poids = typedLit(effectifs.map { case (l, n) => l -> math.sqrt(maximum / n) }.toMap)
    df.withColumn("poids", poids(col("label")))
  }

  // affiche les métriques et renvoie (macro F1, taux de faux positifs)
  def evaluer(nom: String, pred: DataFrame): (Double, Double) = {
    val cm = pred.groupBy("label", "predicted_label").count().collect()
      .map(r => (r.getString(0), r.getString(1), r.getLong(2)))
    val total = cm.map(_._3).sum.toDouble
    noter(s"\n--- $nom ---")
    noter(f"${"Classe"}%-28s ${"Precision"}%9s ${"Recall"}%9s ${"F1"}%9s ${"Lignes"}%9s")
    val stats = cm.map(_._1).distinct.sorted.map { c =>
      val vp = cm.filter(x => x._1 == c && x._2 == c).map(_._3).sum.toDouble
      val reel = cm.filter(_._1 == c).map(_._3).sum.toDouble
      val predit = cm.filter(_._2 == c).map(_._3).sum.toDouble
      val p = if (predit == 0) 0.0 else vp / predit
      val r = if (reel == 0) 0.0 else vp / reel
      val f = if (p + r == 0) 0.0 else 2 * p * r / (p + r)
      noter(f"$c%-28s $p%9.4f $r%9.4f $f%9.4f ${reel.toLong}%9d")
      (p, r, f, reel)
    }
    val accuracy = cm.filter(x => x._1 == x._2).map(_._3).sum / total
    val macroF1 = stats.map(_._3).sum / stats.length
    val benins = cm.filter(_._1 == "BENIGN").map(_._3).sum.toDouble
    val fauxPositifs =
      cm.filter(x => x._1 == "BENIGN" && x._2 != "BENIGN").map(_._3).sum / math.max(benins, 1.0)
    noter(f"Accuracy            : $accuracy%.4f")
    noter(f"Precision ponderee  : ${stats.map(s => s._1 * s._4).sum / total}%.4f")
    noter(f"Recall pondere      : ${stats.map(s => s._2 * s._4).sum / total}%.4f")
    noter(f"F1 pondere          : ${stats.map(s => s._3 * s._4).sum / total}%.4f")
    noter(f"Macro F1            : $macroF1%.4f")
    noter(f"Taux de faux positifs : $fauxPositifs%.4f")
    noter("Matrice de confusion (reel -> predit : nombre)")
    cm.sortBy(x => (x._1, x._2)).foreach(x => noter(s"  ${x._1} -> ${x._2} : ${x._3}"))
    (macroF1, fauxPositifs)
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.appName("Job2").master("local[*]")
      .config("spark.sql.shuffle.partitions", "64")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    // ---------------------------------------------------------------
    titre("1. Selection des variables")
    var train = spark.read.parquet("sortie/train")
    val test = spark.read.parquet("sortie/test")
    if (Fraction < 1.0) {
      // les classes rares sont gardées en entier
      val fractions = train.groupBy("label").count().collect()
        .map(r => r.getString(0) -> (if (r.getLong(1) < 5000) 1.0 else Fraction)).toMap
      train = train.stat.sampleBy("label", fractions, Seed)
    }
    train = train.cache()
    val exclues = Set("event_id", "flow_id", "source_ip", "source_port",
      "destination_ip", "timestamp", "label", "protocol")
    val numeriques = train.columns.filterNot(exclues.contains)
    noter(s"Lignes d'entrainement : ${train.count()} (fraction $Fraction)")
    noter(s"Variables : ${numeriques.length} numeriques + protocol")

    // ---------------------------------------------------------------
    titre("2. Transformation des variables categorielles")
    // ajusté à part : en streaming, le label n'existe pas
    val labels = new StringIndexer().setInputCol("label").setOutputCol("label_index").fit(train)
    val indexProtocole = new StringIndexer()
      .setInputCol("protocol").setOutputCol("protocol_index").setHandleInvalid("keep")
    val oneHot = new OneHotEncoder().setInputCol("protocol_index").setOutputCol("protocol_vec")
    noter(s"Classes : ${labels.labelsArray(0).mkString(", ")}")

    // ---------------------------------------------------------------
    titre("3. Assemblage des variables")
    val assembleur = new VectorAssembler()
      .setInputCols(numeriques :+ "protocol_vec").setOutputCol("features_brutes")
    // met les variables à la même échelle (utile à la régression logistique)
    val normaliseur = new StandardScaler().setInputCol("features_brutes").setOutputCol("features")

    // ---------------------------------------------------------------
    titre("4. Pipeline MLlib")
    // redonne le nom de la classe à partir du numéro prédit
    val retourNom = new IndexToString().setInputCol("prediction")
      .setOutputCol("predicted_label").setLabels(labels.labelsArray(0))
    def pipeline(algo: PipelineStage) = new Pipeline().setStages(
      Array(indexProtocole, oneHot, assembleur, normaliseur, algo, retourNom))
    noter("protocol -> index -> one-hot -> assemblage -> normalisation -> modele -> nom de classe")

    // ---------------------------------------------------------------
    titre("5 et 6. Entrainement et evaluation")
    val modeles = Seq[(String, PipelineStage)](
      "Logistic Regression" -> new LogisticRegression()
        .setLabelCol("label_index").setWeightCol("poids").setMaxIter(50).setRegParam(0.001),
      "Decision Tree" -> new DecisionTreeClassifier()
        .setLabelCol("label_index").setWeightCol("poids").setMaxDepth(12).setSeed(Seed),
      "Random Forest" -> new RandomForestClassifier()
        .setLabelCol("label_index").setWeightCol("poids").setNumTrees(30).setMaxDepth(12).setSeed(Seed))

    // le modèle est choisi sur une validation, jamais sur le test
    val Array(apprentissage, validation) = train.randomSplit(Array(0.8, 0.2), Seed)
    val pondere = ponderer(labels.transform(apprentissage)).cache()

    val scores = modeles.map { case (nom, algo) =>
      val debut = System.currentTimeMillis()
      val modele = pipeline(algo).fit(pondere)
      val score = evaluer(s"$nom (validation)", modele.transform(validation))
      noter(s"Duree : ${(System.currentTimeMillis() - debut) / 1000} s")
      (nom, algo, score)
    }

    // ---------------------------------------------------------------
    titre("7. Comparaison et selection")
    scores.foreach { case (nom, _, (f1, fp)) =>
      noter(f"$nom%-22s macro F1 = $f1%.4f   faux positifs = $fp%.4f") }
    // meilleur macro F1 ; à égalité, le moins de faux positifs
    val (meilleur, algo, _) = scores.maxBy { case (_, _, (f1, fp)) => (f1, -fp) }
    noter(s"Modele retenu : $meilleur")

    // ---------------------------------------------------------------
    titre("8. Modele final, test et sauvegarde")
    val modeleFinal = pipeline(algo).fit(ponderer(labels.transform(train)))
    modeleFinal.write.overwrite().save("sortie/modele")
    // on recharge le modèle pour vérifier qu'il est bien utilisable
    val recharge = PipelineModel.load("sortie/modele")
    evaluer(s"$meilleur (test)", recharge.transform(test))

    // variables les plus utiles, pour les arbres
    recharge.stages(4) match {
      case m: RandomForestClassificationModel => importances(m.featureImportances.toArray)
      case m: DecisionTreeClassificationModel => importances(m.featureImportances.toArray)
      case _ =>
    }
    def importances(valeurs: Array[Double]): Unit = {
      val noms = numeriques ++ Array.tabulate(valeurs.length - numeriques.length)(i => s"protocol_$i")
      noter("\n15 variables les plus importantes :")
      noms.zip(valeurs).sortBy(-_._2).take(15).foreach { case (n, v) => noter(f"  $n%-32s $v%.4f") }
    }

    java.nio.file.Files.write(java.nio.file.Paths.get("sortie/rapport_modeles.txt"),
      rapport.toString.getBytes("UTF-8"))
    println("\nModele : sortie/modele ; rapport : sortie/rapport_modeles.txt")
    spark.stop()
  }
}