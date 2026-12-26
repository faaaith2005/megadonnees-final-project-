import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.evaluation.RegressionEvaluator
import org.apache.spark.ml.regression.{RandomForestRegressionModel, RandomForestRegressor}
import org.apache.spark.ml.tuning.{CrossValidator, ParamGridBuilder}

object AirbnbD {

  def cross_validation(spark: SparkSession): Unit = {
    import spark.implicits._
    // Données nettoyées (Q2, membre B)
    val airbnb_data = AirbnbB.preparerDonnees(spark).cache()
    // Diviser les données : entraînement 80 % / test 20 %, validation prise dans l'entraînement (Q5-Q6, membre C)
    val (_, test, apprentissage, validation) = AirbnbC.decouper(airbnb_data)
    // Pipeline (Q3-Q4, membre B) : la forêt aléatoire est la dernière étape
    val pipeline = AirbnbB.construirePipeline()
    val RF_regressor = pipeline.getStages.last.asInstanceOf[RandomForestRegressor]

    // Q7 : grille de paramètres (petite : 2 x 2 x 2 = 8 combinaisons)
    val paramGrid = new ParamGridBuilder()
      .addGrid(RF_regressor.numTrees, Array(20, 50))
      .addGrid(RF_regressor.maxDepth, Array(5, 10))
      .addGrid(RF_regressor.minInstancesPerNode, Array(1, 5)).build()
    println(s"Grille : ${paramGrid.length} combinaisons")

    // Q8 : évaluer les performances avec la RMSE
    val evaluator = new RegressionEvaluator().setLabelCol("price")
      .setPredictionCol("prediction").setMetricName("rmse")
    val crossvalid = new CrossValidator().setEstimator(pipeline)
      .setEstimatorParamMaps(paramGrid).setEvaluator(evaluator).setNumFolds(3).setSeed(42)

    // Apprentissage de l'algorithme avec les données d'apprentissage : la validation et le test
    // ne sont jamais vus pendant la validation croisée
    val model = crossvalid.fit(apprentissage)

    // RMSE moyenne (3 plis) de chaque combinaison, de la meilleure à la moins bonne
    paramGrid.zip(model.avgMetrics).sortBy(_._2).foreach { case (params, rmse) =>
      println(f"RMSE = $rmse%.2f <- " + params.toSeq.map(p => s"${p.param.name}=${p.value}").mkString(", "))
    }
    val best_model = model.bestModel.asInstanceOf[PipelineModel]
    val best_RF = best_model.stages.last.asInstanceOf[RandomForestRegressionModel]
    println(s"Meilleur modele : numTrees=${best_RF.getNumTrees}, maxDepth=${best_RF.getMaxDepth}, " +
      s"minInstancesPerNode=${best_RF.getMinInstancesPerNode}")

    // Effectuer les prédictions sur la validation et sur le test (deux jeux jamais vus)
    val predictions_validation = best_model.transform(validation)
    val predictions = best_model.transform(test)
    println("RMSE validation : " + evaluator.evaluate(predictions_validation))
    println("RMSE test : " + evaluator.evaluate(predictions))
    println("MAE test : " + evaluator.setMetricName("mae").evaluate(predictions))
    println("R2 test : " + evaluator.setMetricName("r2").evaluate(predictions))
    // Référence : toujours prédire le prix moyen des données d'apprentissage
    val prix_moyen = apprentissage.agg(avg("price")).first().getDouble(0)
    println(s"Reference (prix moyen = $prix_moyen) : RMSE = " +
      evaluator.setMetricName("rmse").evaluate(test.withColumn("prediction", lit(prix_moyen))))

    // Q9 : résultat des prédictions du meilleur modèle
    predictions.select('id, 'neighbourhood, 'room_type, 'price,
        round('prediction, 2).alias("prediction"), round('prediction - 'price, 2).alias("erreur"))
      .show(20, false)
    // Prix moyen réel et prédit par type de logement
    predictions.groupBy("room_type")
      .agg(count("*").alias("annonces"), round(avg("price"), 2).alias("prix_moyen_reel"),
        round(avg("prediction"), 2).alias("prix_moyen_predit"))
      .sort('annonces.desc).show(false)

    // Importance des variables du meilleur modèle (noms lus dans les métadonnées de "features")
    val attrs = best_model.transform(test.limit(1)).schema("features").metadata
      .getMetadata("ml_attr").getMetadata("attrs")
    val noms = Seq("numeric", "binary").filter(attrs.contains).flatMap(t => attrs.getMetadataArray(t))
      .map(m => m.getLong("idx").toInt -> m.getString("name")).toMap
    best_RF.featureImportances.toArray.zipWithIndex.sortBy(-_._1).take(10).foreach { case (imp, i) =>
      println(f"${noms.getOrElse(i, s"f$i")}%-45s $imp%.4f")
    }
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.appName("AirbnbD").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    println("=== Q7-Q9 : grille de parametres, Cross Validation (RMSE) et predictions ===")
    cross_validation(spark)
    spark.stop()
  }
}
