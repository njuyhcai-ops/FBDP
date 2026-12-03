package edu.fin.exp4

import org.apache.spark.sql.SparkSession

import java.nio.file.{Files, Paths}

object Exp4Driver {
  def main(args: Array[String]): Unit = {
    if (args.length != 1) {
      System.err.println("用法: spark-submit --class edu.fin.exp4.Exp4Driver exp4.jar <实验四目录>")
      sys.exit(2)
    }
    val base = args(0)
    val profile = base + "/customer_profile.csv"
    val finance = base + "/customer_finance.csv"
    val out = base + "/output"
    val shots = base + "/screenshots"
    Files.createDirectories(Paths.get(out))
    Files.createDirectories(Paths.get(shots))

    val spark = SparkSession.builder
      .appName("FinExp4")
      .config("spark.hadoop.fs.defaultFS", "file:///")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    println("Spark " + spark.version)
    println("Scala " + scala.util.Properties.versionNumberString)
    try {
      Task1Rdd.run(spark, profile, finance, out)
      CustTable.register(spark, profile, finance)
      Task2Sql.run(spark, out)
      Task3Ml.run(spark, out, shots)
    } finally {
      spark.stop()
    }
  }
}
