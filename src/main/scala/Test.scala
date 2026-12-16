import org.apache.spark.sql.SparkSession

object Test {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.appName("Test").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    // écrire 5 lignes sur le disque, puis les relire
    spark.range(5).write.mode("overwrite").parquet("data/test_ecriture")
    println("Ecriture OK : " + spark.read.parquet("data/test_ecriture").count() + " lignes")

    spark.stop()
  }
}