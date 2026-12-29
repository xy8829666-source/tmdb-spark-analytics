package tmdb.dataframe
import tmdb.common._
import tmdb.common.DFUtils._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** A10：公司平均分与电影数量。核心计算使用DataFrame API，JSON数组由公共读取层from_json解析。 */
object DF_A10_CompanyRatingVsCount {
  def run(m:DataFrame):Vector[Map[String,Any]] = {
    rows(explodeNames(m.filter(rated),"production_companies").groupBy("name").agg(count(lit(1)).as("count"),avg("vote_average").as("average")).orderBy("name"))
  }
  // 参数：输入CSV（本地或HDFS）、本地结果根目录。IDE中可直接运行。
  def main(args:Array[String]):Unit=ResultExporter.standalone(args,"dataframe","A10")((_:RDD[Movie])=>Vector.empty, run _)
}
