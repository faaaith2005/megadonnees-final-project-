import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.evaluation.RegressionEvaluator
import org.apache.spark.ml.regression.{RandomForestRegressionModel, RandomForestRegressor}
import org.apache.spark.ml.tuning.{CrossValidator, ParamGridBuilder}

object AirbnbD {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.appName("AirbnbD").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    // Q2 : nettoyage (membre B), Q3-Q4 : pipeline (membre B), Q5-Q6 : découpage (membre C)
    val propre = AirbnbB.preparerDonnees(spark).cache()
    val pipeline = AirbnbB.construirePipeline()
    val (train, test, apprentissage, validation) = AirbnbC.decouper(propre)

    // la forêt aléatoire est la dernière étape du pipeline
    val rf = pipeline.getStages.last.asInstanceOf[RandomForestRegressor]

    // Q7 : grille de paramètres (petite : 2 x 2 x 2 = 8 combinaisons)
    val paramGrid = new ParamGridBuilder()
      .addGrid(rf.numTrees, Array(20, 50))
      .addGrid(rf.maxDepth, Array(5, 10))
      .addGrid(rf.minInstancesPerNode, Array(1, 5))
      .build()
    println(s"=== Q7 : grille de ${paramGrid.length} combinaisons ===")
    paramGrid.foreach(p => println(p.toSeq.map(x => s"${x.param.name}=${x.value}").mkString(", ")))

    // Q8 : validation croisée (3 plis) avec la RMSE comme métrique
    val evaluator = new RegressionEvaluator()
      .setLabelCol("price")
      .setPredictionCol("prediction")
      .setMetricName("rmse")

    val crossvalid = new CrossValidator()
      .setEstimator(pipeline)
      .setEstimatorParamMaps(paramGrid)
      .setEvaluator(evaluator)
      .setNumFolds(3)
      .setSeed(42)

    // apprentissage sur les 80 % d'entraînement (le test n'est jamais vu)
    val model = crossvalid.fit(train)

    println("=== Q8 : RMSE moyenne de chaque combinaison (3 plis) ===")
    paramGrid.zip(model.avgMetrics).sortBy(_._2).foreach { case (p, rmse) =>
      println(f"RMSE = $rmse%.2f  <-  " + p.toSeq.map(x => s"${x.param.name}=${x.value}").mkString(", "))
    }

    val meilleur = model.bestModel.asInstanceOf[PipelineModel]
    val meilleurRf = meilleur.stages.last.asInstanceOf[RandomForestRegressionModel]
    println(s"Meilleur modèle : numTrees=${meilleurRf.getNumTrees}, maxDepth=${meilleurRf.getMaxDepth}, " +
      s"minInstancesPerNode=${meilleurRf.getMinInstancesPerNode}")

    // contrôle sur la validation (Q6) et sur le test (Q5)
    val predValidation = meilleur.transform(validation)
    val predictions = meilleur.transform(test)
    val r2 = new RegressionEvaluator().setLabelCol("price").setMetricName("r2")
    val mae = new RegressionEvaluator().setLabelCol("price").setMetricName("mae")
    println(f"Validation : RMSE = ${evaluator.evaluate(predValidation)}%.2f")
    println(f"Test       : RMSE = ${evaluator.evaluate(predictions)}%.2f, " +
      f"MAE = ${mae.evaluate(predictions)}%.2f, R2 = ${r2.evaluate(predictions)}%.3f")

    // référence : prédire toujours le prix moyen de l'entraînement
    val moyenne = train.agg(avg("price")).first().getDouble(0)
    val rmseRef = evaluator.evaluate(test.withColumn("prediction", lit(moyenne)))
    println(f"Référence (prix moyen = $moyenne%.2f) : RMSE = $rmseRef%.2f")

    // Q9 : prédictions du meilleur modèle sur les données de test
    println("=== Q9 : prédictions du meilleur modèle (test) ===")
    predictions
      .select(col("id"), col("neighbourhood"), col("room_type"), col("price"),
        round(col("prediction"), 2).alias("prediction"),
        round(col("prediction") - col("price"), 2).alias("erreur"))
      .show(20, false)

    println("=== Q9 : prix moyen réel / prédit par type de logement (test) ===")
    predictions.groupBy("room_type")
      .agg(count("*").alias("annonces"),
        round(avg("price"), 2).alias("prix_moyen_reel"),
        round(avg("prediction"), 2).alias("prix_moyen_predit"))
      .orderBy(desc("annonces")).show(false)

    println("=== Importance des variables (meilleur modèle) ===")
    val noms = meilleur.transform(test.limit(1)).schema("features")
      .metadata.getMetadata("ml_attr").getMetadata("attrs")
    val attrs = Seq("numeric", "binary").filter(noms.contains)
      .flatMap(t => noms.getMetadataArray(t)).map(m => (m.getLong("idx").toInt, m.getString("name")))
      .toMap
    meilleurRf.featureImportances.toArray.zipWithIndex.sortBy(-_._1).take(10).foreach { case (imp, i) =>
      println(f"${attrs.getOrElse(i, s"f$i")}%-45s $imp%.4f")
    }

    spark.stop()
  }
}
