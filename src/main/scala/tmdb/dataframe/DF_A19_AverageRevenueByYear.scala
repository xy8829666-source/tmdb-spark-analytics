package tmdb.dataframe
import tmdb.common._
import tmdb.common.DFUtils._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** A19：年度平均票房。核心计算使用DataFrame API，JSON数组由公共读取层from_json解析。 */
object DF_A19_AverageRevenueByYear {
  def run(m:DataFrame):Vector[Map[String,Any]] = {
    rows(m.filter(isPositive("revenue") && col("year").between(1960,2015)).groupBy("year").agg(count(lit(1)).as("count"),avg("revenue").as("average")).orderBy("year"))
  }
  // 参数：输入CSV（本地或HDFS）、本地结果根目录。IDE中可直接运行。
  def main(args:Array[String]):Unit=ResultExporter.standalone(args,"dataframe","A19")((_:RDD[Movie])=>Vector.empty, run _)
}
