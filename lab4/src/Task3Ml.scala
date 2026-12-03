package edu.fin.exp4

import org.apache.spark.ml.{Pipeline, PipelineStage}
import org.apache.spark.ml.classification.{RandomForestClassificationModel, RandomForestClassifier}
import org.apache.spark.ml.evaluation.BinaryClassificationEvaluator
import org.apache.spark.ml.feature.{OneHotEncoder, OneHotEncoderModel, StringIndexer, StringIndexerModel, VectorAssembler}
import org.apache.spark.ml.linalg.Vector
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, lit, when}

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.util.Locale
import scala.collection.mutable.ArrayBuffer

/** 以 bad_good 为标签的随机森林。randomSeed 固定为 42。不用全是 0 的保有月数，资产总额与 AUM 重复，只留 AUM。 */
object Task3Ml {
  val RandomSeed = 42L
  val Threshold = 0.5

  private val numeric = Array(
    "account_cnt", "product_cnt", "open_cnt", "lost_cnt", "churn",
    "log_aum", "log_debt", "debt_ratio",
    "log_saving", "log_fina", "log_fond", "log_nadebt",
    "log_dr_amt", "log_cr_amt",
    "dr_cnt", "cr_cnt", "txn_cnt",
    "flow_to_aum", "saving_share"
  )

  def run(spark: SparkSession, outDir: String, shotDir: String): Unit = {
    println("[任务3] randomSeed = " + RandomSeed + "，阈值 = " + Threshold)
    println("[任务3] 不用 CUST_TENURE_MONTHS、CUST_ASSET_AMT、CUST_ID、OPEN_ORG_NUM")

    val data = spark.sql(
      """
        |SELECT cust_id, gender, idf_typ_cd,
        |  CAST(bad_good AS DOUBLE) AS label,
        |  account_cnt, product_cnt, open_cnt, lost_cnt,
        |  CASE WHEN open_cnt = 0 THEN 0.0 ELSE lost_cnt / open_cnt END AS churn,
        |  LN(1 + aum) AS log_aum,
        |  LN(1 + debt_amt) AS log_debt,
        |  debt_amt / (aum + 1) AS debt_ratio,
        |  LN(1 + saving_amt) AS log_saving,
        |  LN(1 + fina_amt) AS log_fina,
        |  LN(1 + fond_amt) AS log_fond,
        |  LN(1 + nadebt_amt) AS log_nadebt,
        |  LN(1 + dr_amt) AS log_dr_amt,
        |  LN(1 + cr_amt) AS log_cr_amt,
        |  dr_cnt, cr_cnt, dr_cnt + cr_cnt AS txn_cnt,
        |  (cr_amt - dr_amt) / (aum + 1) AS flow_to_aum,
        |  saving_amt / (aum + 1) AS saving_share
        |FROM cust
        |""".stripMargin
    ).repartition(2, col("cust_id")).cache()

    val total = data.count()
    val Array(train, test) = data.randomSplit(Array(0.7, 0.3), RandomSeed)
    train.cache()
    test.cache()
    val nTrain = train.count()
    val nTest = test.count()
    val nPos = train.filter("label = 1.0").count()
    val nNeg = nTrain - nPos
    val wPos = nTrain / (2.0 * nPos)
    val wNeg = nTrain / (2.0 * nNeg)
    println("[任务3] 全量 " + total + "，训练 " + nTrain + "，测试 " + nTest)
    println("[任务3] 训练集逾期 " + nPos + "，正常 " + nNeg +
      String.format(Locale.US, "，权重 逾期 %.4f，正常 %.4f", Double.box(wPos), Double.box(wNeg)))

    val trainW = train.withColumn("weight", when(col("label") === 1.0, lit(wPos)).otherwise(lit(wNeg)))

    val genderIndexer = new StringIndexer()
      .setInputCol("gender").setOutputCol("gender_idx").setHandleInvalid("keep")
    val idfIndexer = new StringIndexer()
      .setInputCol("idf_typ_cd").setOutputCol("idf_idx").setHandleInvalid("keep")
    val encoder = new OneHotEncoder()
      .setInputCols(Array("gender_idx", "idf_idx"))
      .setOutputCols(Array("gender_oh", "idf_oh"))
      .setDropLast(false)
      .setHandleInvalid("keep")
    val assembler = new VectorAssembler()
      .setInputCols(numeric :+ "gender_oh" :+ "idf_oh")
      .setOutputCol("features")
      .setHandleInvalid("keep")
    val rf = new RandomForestClassifier()
      .setFeaturesCol("features")
      .setLabelCol("label")
      .setWeightCol("weight")
      .setNumTrees(40)
      .setMaxDepth(8)
      .setMinInstancesPerNode(20)
      .setFeatureSubsetStrategy("sqrt")
      .setSubsamplingRate(0.8)
      .setImpurity("gini")
      .setSeed(RandomSeed)
      .setThresholds(Array(Threshold, Threshold))

    val model = new Pipeline()
      .setStages(Array[PipelineStage](genderIndexer, idfIndexer, encoder, assembler, rf))
      .fit(trainW)

    val genderModel = model.stages(0).asInstanceOf[StringIndexerModel]
    val idfModel = model.stages(1).asInstanceOf[StringIndexerModel]
    val encoderModel = model.stages(2).asInstanceOf[OneHotEncoderModel]
    val rfModel = model.stages(4).asInstanceOf[RandomForestClassificationModel]
    println("[任务3] 性别取值（按频数） " + genderModel.labelsArray(0).mkString("[", ", ", "]"))
    println("[任务3] 证件类型取值（按频数） " + idfModel.labelsArray(0).mkString("[", ", ", "]"))
    println("[任务3] 特征数 " + rfModel.numFeatures +
      "，树 " + rfModel.trees.length +
      "，节点 " + rfModel.totalNumNodes)
    println("[任务3] 独热类别数 " + encoderModel.categorySizes.mkString("[", ", ", "]"))

    val pred = model.transform(test).cache()
    val rocAuc = new BinaryClassificationEvaluator()
      .setLabelCol("label").setRawPredictionCol("rawPrediction").setMetricName("areaUnderROC")
      .evaluate(pred)
    val prAuc = new BinaryClassificationEvaluator()
      .setLabelCol("label").setRawPredictionCol("rawPrediction").setMetricName("areaUnderPR")
      .evaluate(pred)

    val rows = pred.select("cust_id", "prediction", "label", "probability").collect().sortBy(_.getString(0))
    var tp, tn, fp, fn = 0L
    val lines = ArrayBuffer[String]()
    val scores = ArrayBuffer[(Double, Double)]()
    rows.foreach { row =>
      val yhat = math.round(row.getDouble(1)).toInt
      val y = math.round(row.getDouble(2)).toInt
      val p1 = row.getAs[Vector](3).apply(1)
      lines += row.getString(0) + " " + yhat + " " + y
      scores += ((p1, y.toDouble))
      if (y == 1 && yhat == 1) tp += 1
      else if (y == 0 && yhat == 0) tn += 1
      else if (y == 0 && yhat == 1) fp += 1
      else fn += 1
    }
    TextFiles.writeLines(outDir + "/result3_1", lines)

    val precision = if (tp + fp == 0) 0.0 else tp.toDouble / (tp + fp)
    val recall = if (tp + fn == 0) 0.0 else tp.toDouble / (tp + fn)
    println(String.format(Locale.US, "[任务3] ROC-AUC %.6f", Double.box(rocAuc)))
    println(String.format(Locale.US, "[任务3] PR-AUC %.6f", Double.box(prAuc)))
    println("[任务3] 混淆矩阵 TP " + tp + " TN " + tn + " FP " + fp + " FN " + fn)
    val accuracy = if (lines.isEmpty) 0.0 else (tp + tn).toDouble / lines.size
    println(String.format(Locale.US, "[任务3] Precision %.6f  Recall %.6f  Accuracy %.6f",
      Double.box(precision), Double.box(recall), Double.box(accuracy)))
    println("[任务3] 测试集预测行数 " + lines.size + "，写出 " + outDir + "/result3_1")

    writeRocSvg(scores, rocAuc, shotDir + "/roc.svg")
    println("[任务3] ROC 曲线 " + shotDir + "/roc.svg")

    pred.unpersist()
    train.unpersist()
    test.unpersist()
    data.unpersist()
  }

  /** 按预测概率从高到低扫一遍，画出测试集 ROC，并标上 Spark 算出的 AUC。 */
  def writeRocSvg(scores: Seq[(Double, Double)], auc: Double, path: String): Unit = {
    val ordered = scores.sortBy(-_._1)
    val positives = ordered.count(_._2 >= 0.5)
    val negatives = ordered.length - positives
    val points = ArrayBuffer[(Double, Double)]((0.0, 0.0))
    var hitTp, hitFp = 0L
    var prev = Double.NaN
    ordered.foreach { case (p, y) =>
      if (!prev.isNaN && p != prev) points += ((rate(hitFp, negatives), rate(hitTp, positives)))
      if (y >= 0.5) hitTp += 1 else hitFp += 1
      prev = p
    }
    points += ((rate(hitFp, negatives), rate(hitTp, positives)))

    val drawn = if (points.length <= 400) points else {
      val slim = ArrayBuffer[(Double, Double)](points.head)
      val step = (points.length - 1).toDouble / (400 - 1)
      var i = 1
      while (i < 399) {
        slim += points((i * step).round.toInt)
        i += 1
      }
      slim += points.last
      slim
    }

    val width = 720
    val height = 520
    val left = 70
    val right = 30
    val top = 40
    val bottom = 60
    val plotW = width - left - right
    val plotH = height - top - bottom
    val svg = new StringBuilder
    svg.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n")
    svg.append(s"""<svg xmlns="http://www.w3.org/2000/svg" width="$width" height="$height" viewBox="0 0 $width $height">""" + "\n")
    svg.append("<rect width=\"100%\" height=\"100%\" fill=\"#ffffff\"/>\n")
    svg.append(s"""<text x="$left" y="26" font-family="DejaVu Sans, sans-serif" font-size="16">ROC curve, test set, AUC ${String.format(Locale.US, "%.4f", Double.box(auc))}</text>""" + "\n")
    svg.append(s"""<line x1="$left" y1="$top" x2="$left" y2="${top + plotH}" stroke="#222"/>""" + "\n")
    svg.append(s"""<line x1="$left" y1="${top + plotH}" x2="${left + plotW}" y2="${top + plotH}" stroke="#222"/>""" + "\n")
    svg.append(s"""<line x1="$left" y1="${top + plotH}" x2="${left + plotW}" y2="$top" stroke="#bbbbbb" stroke-dasharray="4 4"/>""" + "\n")
    svg.append("<polyline fill=\"none\" stroke=\"#1f4e79\" stroke-width=\"2\" points=\"")
    drawn.foreach { case (px, py) =>
      val x = left + px * plotW
      val y = top + (1.0 - py) * plotH
      svg.append(String.format(Locale.US, "%.2f,%.2f ", Double.box(x), Double.box(y)))
    }
    svg.append("\"/>\n")
    svg.append(s"""<text x="${left + plotW / 2 - 70}" y="${height - 18}" font-family="DejaVu Sans, sans-serif" font-size="13">False positive rate</text>""" + "\n")
    svg.append(s"""<text transform="translate(22 ${top + plotH / 2 + 50}) rotate(-90)" font-family="DejaVu Sans, sans-serif" font-size="13">True positive rate</text>""" + "\n")
    svg.append("</svg>\n")
    Files.write(Paths.get(path), svg.toString.getBytes(StandardCharsets.UTF_8))
  }

  private def rate(hit: Long, total: Long): Double =
    if (total == 0) 0.0 else hit.toDouble / total
}
