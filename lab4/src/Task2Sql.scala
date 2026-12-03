package edu.fin.exp4

import org.apache.spark.sql.{Row, SparkSession}

import java.util.Locale

object Task2Sql {
  def run(spark: SparkSession, outDir: String): Unit = {
    val avgAum = spark.sql(
      """
        |SELECT open_org_num, COUNT(*) AS cust_cnt, AVG(aum) AS avg_aum
        |FROM cust
        |GROUP BY open_org_num
        |HAVING COUNT(*) >= 100
        |ORDER BY avg_aum DESC, open_org_num
        |LIMIT 10
        |""".stripMargin)
    val top = avgAum.collect().map { row =>
      row.getString(0) + " " + longOf(row, 1) + " " + fmt(doubleOf(row, 2))
    }
    TextFiles.writeLines(outDir + "/result2_1", top)
    println("[任务2.1] 户均资产前 10:")
    top.foreach(line => println("  " + line))

    val top3 = spark.sql(
      """
        |SELECT idf_typ_cd, cust_id, aum FROM (
        |  SELECT idf_typ_cd, cust_id, aum,
        |         ROW_NUMBER() OVER (PARTITION BY idf_typ_cd
        |                            ORDER BY aum DESC, cust_id) AS rn
        |  FROM cust
        |) t WHERE rn <= 3
        |ORDER BY idf_typ_cd, rn
        |""".stripMargin)
    val byId = top3.collect().map { row =>
      row.getString(0) + " " + row.getString(1) + " " + fmt(doubleOf(row, 2))
    }
    TextFiles.writeLines(outDir + "/result2_2", byId)
    println("[任务2.2] 证件类型前 3 名共 " + byId.length + " 行")

    val tiers = spark.sql(
      """
        |SELECT tier, COUNT(*) AS cust_cnt,
        |  SUM(CASE WHEN bad_good = 1 THEN 1 ELSE 0 END) * 100.0 / COUNT(*) AS bad_rate,
        |  AVG(aum) AS avg_aum,
        |  AVG(CASE WHEN open_cnt = 0 THEN 0.0 ELSE lost_cnt / open_cnt END) * 100.0 AS churn_rate
        |FROM (
        |  SELECT bad_good, aum, open_cnt, lost_cnt,
        |    CASE
        |      WHEN product_cnt <= 1 THEN '0～1'
        |      WHEN product_cnt <= 3 THEN '2～3'
        |      WHEN product_cnt <= 5 THEN '4～5'
        |      WHEN product_cnt <= 8 THEN '6～8'
        |      ELSE '9～16'
        |    END AS tier,
        |    CASE
        |      WHEN product_cnt <= 1 THEN 1
        |      WHEN product_cnt <= 3 THEN 2
        |      WHEN product_cnt <= 5 THEN 3
        |      WHEN product_cnt <= 8 THEN 4
        |      ELSE 5
        |    END AS tier_ord
        |  FROM cust
        |) t
        |GROUP BY tier, tier_ord
        |ORDER BY tier_ord
        |""".stripMargin)
    val tierLines = tiers.collect().map { row =>
      row.getString(0) + " " + longOf(row, 1) + " " +
        pct(doubleOf(row, 2)) + " " + fmt(doubleOf(row, 3)) + " " + pct(doubleOf(row, 4))
    }
    TextFiles.writeLines(outDir + "/result2_3", tierLines)
    println("[任务2.3] 产品档位:")
    tierLines.foreach(line => println("  " + line))
  }

  private def longOf(row: Row, i: Int): Long = row.get(i).asInstanceOf[java.lang.Number].longValue
  private def doubleOf(row: Row, i: Int): Double = row.get(i).asInstanceOf[java.lang.Number].doubleValue
  private def fmt(v: Double): String = String.format(Locale.US, "%.2f", Double.box(v))
  private def pct(v: Double): String = String.format(Locale.US, "%.2f%%", Double.box(v))
}
