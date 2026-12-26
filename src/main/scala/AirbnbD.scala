import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.evaluation.RegressionEvaluator
import org.apache.spark.ml.regression.{RandomForestRegressionModel, RandomForestRegressor}
import org.apache.spark.ml.tuning.{CrossValidator, ParamGridBuilder}

object AirbnbD {

  // Prix au-delà duquel une annonce est retirée des données d'apprentissage (proche du 99e centile, 995 $)
  val PRIX_MAX = 1000.0

  // Q7 et Q8 : grille de paramètres et validation croisée (RMSE) sur les données d'apprentissage
  def cross_validation(spark: SparkSession, apprentissage: DataFrame): PipelineModel = {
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
    return best_model
  }

  // Évaluer le meilleur modèle sur la validation et sur le test (deux jeux jamais vus)
  def evaluation(spark: SparkSession, best_model: PipelineModel, apprentissage: DataFrame,
                 validation: DataFrame, test: DataFrame): Unit = {
    val evaluator = new RegressionEvaluator().setLabelCol("price").setPredictionCol("prediction")
    // Effectuer les prédictions
    val predictions_validation = best_model.transform(validation)
    val predictions = best_model.transform(test)
    println("RMSE validation : " + evaluator.setMetricName("rmse").evaluate(predictions_validation))
    println("RMSE test : " + evaluator.setMetricName("rmse").evaluate(predictions))
    println("MAE test : " + evaluator.setMetricName("mae").evaluate(predictions))
    println("R2 test : " + evaluator.setMetricName("r2").evaluate(predictions))
    // Erreur sur les annonces courantes du test (prix <= PRIX_MAX)
    val predictions_courantes = predictions.filter(col("price") <= PRIX_MAX)
    println("RMSE test (prix <= " + PRIX_MAX + ") : " + evaluator.setMetricName("rmse").evaluate(predictions_courantes))
    println("MAE test (prix <= " + PRIX_MAX + ") : " + evaluator.setMetricName("mae").evaluate(predictions_courantes))
    // Référence : toujours prédire le prix moyen des données d'apprentissage
    val prix_moyen = apprentissage.agg(avg("price")).first().getDouble(0)
    println(s"Reference (prix moyen = $prix_moyen) : RMSE test = " +
      evaluator.setMetricName("rmse").evaluate(test.withColumn("prediction", lit(prix_moyen))))
  }

  // Q9 : résultat des prédictions du meilleur modèle
  def predictions(spark: SparkSession, best_model: PipelineModel, test: DataFrame): Unit = {
    import spark.implicits._
    val predictions = best_model.transform(test)
    predictions.select('id, 'neighbourhood, 'room_type, 'price,
        round('prediction, 2).alias("prediction"), round('prediction - 'price, 2).alias("erreur"))
      .show(20, false)
    // Prix moyen réel et prédit par type de logement
    predictions.groupBy("room_type")
      .agg(count("*").alias("annonces"), round(avg("price"), 2).alias("prix_moyen_reel"),
        round(avg("prediction"), 2).alias("prix_moyen_predit"))
      .sort('annonces.desc).show(false)

    // Importance des variables du meilleur modèle (noms lus dans les métadonnées de "features")
    val best_RF = best_model.stages.last.asInstanceOf[RandomForestRegressionModel]
    val attrs = predictions.schema("features").metadata.getMetadata("ml_attr").getMetadata("attrs")
    val noms = Seq("numeric", "binary").filter(attrs.contains).flatMap(t => attrs.getMetadataArray(t))
      .map(m => m.getLong("idx").toInt -> m.getString("name")).toMap
    best_RF.featureImportances.toArray.zipWithIndex.sortBy(-_._1).take(10).foreach { case (imp, i) =>
      println(f"${noms.getOrElse(i, s"f$i")}%-45s $imp%.4f")
    }
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.appName("AirbnbD").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    // Données nettoyées (Q2, membre B)
    val airbnb_data = AirbnbB.preparerDonnees(spark).cache()
    // Diviser les données : entraînement 80 % / test 20 %, validation prise dans l'entraînement (Q5-Q6, membre C)
    val (_, test, apprentissage, validation) = AirbnbC.decouper(airbnb_data)

    // 1) Toutes les annonces d'apprentissage
    println("=== Q7-Q8 (1) : apprentissage complet ===")
    val model_complet = cross_validation(spark, apprentissage)
    evaluation(spark, model_complet, apprentissage, validation, test)

    // 2) Sans les prix extrêmes : seules les données d'apprentissage sont filtrées,
    //    la validation et le test restent identiques pour comparer les deux modèles
    val apprentissage_filtre = apprentissage.filter(col("price") <= PRIX_MAX)
    println(s"=== Q7-Q8 (2) : apprentissage sans les prix > $PRIX_MAX (" +
      s"${apprentissage.count() - apprentissage_filtre.count()} annonces retirees) ===")
    val model_filtre = cross_validation(spark, apprentissage_filtre)
    evaluation(spark, model_filtre, apprentissage_filtre, validation, test)

    // Q9 : prédictions du modèle retenu (apprentissage sans les prix extrêmes)
    println("=== Q9 : predictions du modele retenu ===")
    predictions(spark, model_filtre, test)
    spark.stop()
  }
}
