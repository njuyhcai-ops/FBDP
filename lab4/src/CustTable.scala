package edu.fin.exp4

import org.apache.spark.sql.{DataFrame, SparkSession}

/** 两张 CSV 登记成临时表 cust。机构号、证件类型保持字符串，避免前导 0 被吃掉。 */
object CustTable {
  def register(spark: SparkSession, profilePath: String, financePath: String): Unit = {
    val profile = readCsv(spark, profilePath)
    val finance = readCsv(spark, financePath)
    println("[读表] profile 列: " + profile.columns.mkString("[", ", ", "]"))
    println("[读表] finance 列: " + finance.columns.mkString("[", ", ", "]"))
    profile.createOrReplaceTempView("profile")
    finance.createOrReplaceTempView("finance")
    spark.sql(
      """
        |SELECT
        |  p.CUST_ID AS cust_id,
        |  p.OPEN_ORG_NUM AS open_org_num,
        |  p.IDF_TYP_CD AS idf_typ_cd,
        |  p.GENDER AS gender,
        |  CAST(p.bad_good AS INT) AS bad_good,
        |  CAST(p.CUST_ACCOUNT_CNT AS DOUBLE) AS account_cnt,
        |  CAST(p.CUST_PRODUCT_CNT AS DOUBLE) AS product_cnt,
        |  CAST(p.CUST_TENURE_MONTHS AS DOUBLE) AS tenure_months,
        |  CAST(p.CUST_ACCOUNT_OPEN_CNT AS DOUBLE) AS open_cnt,
        |  CAST(p.CUST_ACCOUNT_LOST_CNT AS DOUBLE) AS lost_cnt,
        |  CAST(f.CUST_AUM AS DOUBLE) AS aum,
        |  CAST(f.CUST_ASSET_AMT AS DOUBLE) AS asset_amt,
        |  CAST(f.CUST_DEBT_AMT AS DOUBLE) AS debt_amt,
        |  CAST(f.CUST_SAVING_AMT AS DOUBLE) AS saving_amt,
        |  CAST(f.CUST_FINA_AMT AS DOUBLE) AS fina_amt,
        |  CAST(f.CUST_FOND_AMT AS DOUBLE) AS fond_amt,
        |  CAST(f.CUST_NADEBT_AMT AS DOUBLE) AS nadebt_amt,
        |  CAST(f.DR_AMT AS DOUBLE) AS dr_amt,
        |  CAST(f.DR_CNT AS DOUBLE) AS dr_cnt,
        |  CAST(f.CR_AMT AS DOUBLE) AS cr_amt,
        |  CAST(f.CR_CNT AS DOUBLE) AS cr_cnt
        |FROM profile p JOIN finance f ON p.CUST_ID = f.CUST_ID
        |""".stripMargin
    ).createOrReplaceTempView("cust")
  }

  private def readCsv(spark: SparkSession, path: String): DataFrame = {
    val raw = spark.read
      .option("header", "true")
      .option("encoding", "UTF-8")
      .option("mode", "FAILFAST")
      .csv(path)
    raw.columns.foldLeft(raw) { (df, name) =>
      if (name.nonEmpty && name.charAt(0) == '\uFEFF') df.withColumnRenamed(name, name.substring(1))
      else df
    }
  }
}
