package edu.fin.exp4

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession

import java.math.{BigDecimal, RoundingMode}
import java.util.Locale

/**
 * 任务1，只用 RDD。
 * textFile 读入，map 成 (客户号, 其余字段)，join 后写成 result1_1。
 * 1.2 和 1.3 再读这个文件。
 */
object Task1Rdd {
  def run(spark: SparkSession, profilePath: String, financePath: String, outDir: String): Unit = {
    val sc = spark.sparkContext
    val profile = pairs(sc, profilePath)
    val finance = pairs(sc, financePath)

    val badWidth = sc.longAccumulator("badWidth")
    val merged = profile.join(finance)
      .sortByKey(ascending = true, numPartitions = 1)
      .map { case (id, (left, right)) =>
        val line = id + " " + left + " " + right
        if (line.split(" ", -1).length != 21) badWidth.add(1)
        line
      }

    val mergedPath = outDir + "/result1_1"
    TextFiles.saveSingle(merged, mergedPath)
    val rows = sc.textFile(mergedPath).count()
    println("[任务1.1] 合并行数 " + rows + "，列数不为 21 的行 " + badWidth.value)
    println("[任务1.1] 写出 " + mergedPath)

    val lines = sc.textFile(mergedPath)
    writeOrgStats(lines, outDir + "/result1_2")
    writeActive(lines, outDir + "/result1_3")
  }

  private def pairs(sc: org.apache.spark.SparkContext, path: String) =
    sc.textFile(path)
      .map(TextFiles.stripBom)
      .filter { line =>
        if (line.isEmpty) false
        else {
          val comma = line.indexOf(',')
          val first = if (comma < 0) line else line.substring(0, comma)
          first != "CUST_ID"
        }
      }
      .map { line =>
        val fields = line.split(",", -1)
        (fields(0), fields.drop(1).mkString(" "))
      }

  private def writeOrgStats(lines: RDD[String], path: String): Unit = {
    val rows = lines.map { line =>
      val f = line.split(" ", -1)
      val bad = if (f(4) == "1") 1L else 0L
      (f(1), (1L, cents(f(11)), cents(f(12)), bad))
    }.reduceByKey { case ((c1, a1, d1, b1), (c2, a2, d2, b2)) =>
      (c1 + c2, a1 + a2, d1 + d2, b1 + b2)
    }.collect().sortBy(_._1)

    val out = rows.map { case (org, (count, asset, debt, bad)) =>
      org + " " + count + "," + money(asset) + "," + money(debt) + "，" + bad
    }
    TextFiles.writeLines(path, out)
    println("[任务1.2] 机构数 " + out.length + "，写出 " + path)
  }

  private def writeActive(lines: RDD[String], path: String): Unit = {
    val rows = lines.map { line =>
      val f = line.split(" ", -1)
      val txn = f(18).toDouble + f(20).toDouble
      val product = f(6).toDouble.toInt
      val active = if (txn >= 1.0 && product >= 2) 1L else 0L
      (f(1), (active, 1L))
    }.reduceByKey { case ((a1, t1), (a2, t2)) =>
      (a1 + a2, t1 + t2)
    }.collect().sortBy { case (org, (active, total)) =>
      (-ratio(active, total), org)
    }

    val out = rows.map { case (org, (active, total)) =>
      org + " " + active + " " + total + " " +
        String.format(Locale.US, "%.2f%%", Double.box(100.0 * active / total))
    }
    TextFiles.writeLines(path, out)
    println("[任务1.3] 机构数 " + out.length + "，写出 " + path)
    if (out.nonEmpty) {
      println("[任务1.3] 活跃占比最高 " + out.head)
      println("[任务1.3] 活跃占比最低 " + out.last)
    }
  }

  private def ratio(active: Long, total: Long): Double =
    if (total == 0) 0.0 else active.toDouble / total

  def cents(text: String): Long = {
    if (text == null || text.isEmpty) 0L
    else new BigDecimal(text).movePointRight(2).setScale(0, RoundingMode.HALF_UP).longValueExact()
  }

  def money(cents: Long): String = {
    val sign = if (cents < 0) -1 else 1
    val value = math.abs(cents)
    val body = (value / 100) + "." + String.format(Locale.US, "%02d", Long.box(value % 100))
    if (sign < 0) "-" + body else body
  }
}
