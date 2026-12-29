package tmdb.dataframe
import tmdb.common._
import tmdb.common.DFUtils._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** A04：常见时长（数量>100）。核心计算使用DataFrame API，JSON数组由公共读取层from_json解析。 */
object DF_A04_RuntimeDistribution {
  def run(m:DataFrame):Vector[Map[String,Any]] = {
    rows(m.filter(isPositive("runtime")).groupBy(col("runtime").as("name")).count().filter(col("count")>100).orderBy(desc("count"),asc("name")).limit(999))
  }
  // 参数：输入CSV（本地或HDFS）、本地结果根目录。IDE中可直接运行。
  def main(args:Array[String]):Unit=ResultExporter.standalone(args,"dataframe","A04")((_:RDD[Movie])=>Vector.empty, run _)
}
