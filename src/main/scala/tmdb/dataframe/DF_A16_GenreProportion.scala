package tmdb.dataframe
import tmdb.common._
import tmdb.common.DFUtils._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** A16：题材总体比例。核心计算使用DataFrame API，JSON数组由公共读取层from_json解析。 */
object DF_A16_GenreProportion {
  def run(m:DataFrame):Vector[Map[String,Any]] = {
    val c=explodeNames(m,"genres").groupBy("name").count(); val total=c.agg(sum("count").as("total")); rows(c.crossJoin(total).select(col("name"),col("count"),(col("count")/col("total")).as("share")).orderBy(desc("count"),asc("name")))
  }
  // 参数：输入CSV（本地或HDFS）、本地结果根目录。IDE中可直接运行。
  def main(args:Array[String]):Unit=ResultExporter.standalone(args,"dataframe","A16")((_:RDD[Movie])=>Vector.empty, run _)
}
