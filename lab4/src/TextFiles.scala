package edu.fin.exp4

import org.apache.spark.rdd.RDD

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.util.Comparator
import scala.collection.JavaConverters._

object TextFiles {
  def stripBom(line: String): String =
    if (line != null && line.nonEmpty && line.charAt(0) == '\uFEFF') line.substring(1) else line

  def writeLines(path: String, lines: Seq[String]): Unit = {
    val target = Paths.get(path)
    if (target.getParent != null) Files.createDirectories(target.getParent)
    Files.write(target, lines.asJava, StandardCharsets.UTF_8)
  }

  def deleteRecursively(path: Path): Unit = {
    if (!Files.exists(path)) return
    if (Files.isDirectory(path)) {
      val walk = Files.walk(path)
      try {
        walk.sorted(Comparator.reverseOrder[Path]()).forEach { p =>
          Files.deleteIfExists(p)
          ()
        }
      } finally walk.close()
    } else {
      Files.deleteIfExists(path)
    }
  }

  /** 写成一个文本文件，而不是带 part-00000 的目录。 */
  def saveSingle(rdd: RDD[String], path: String): Unit = {
    val target = Paths.get(path).toAbsolutePath
    val tmp = Paths.get(path + ".tmp").toAbsolutePath
    deleteRecursively(tmp)
    Files.deleteIfExists(target)
    if (target.getParent != null) Files.createDirectories(target.getParent)
    rdd.saveAsTextFile(tmp.toString)
    val listed = Files.list(tmp)
    val part = try {
      listed.iterator().asScala.find(_.getFileName.toString.startsWith("part-"))
        .getOrElse(throw new java.io.IOException("没有找到 part 文件: " + tmp))
    } finally listed.close()
    Files.move(part, target)
    deleteRecursively(tmp)
  }
}
