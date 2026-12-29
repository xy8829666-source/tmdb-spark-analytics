package tmdb.dataframe
import tmdb.common._
import tmdb.common.DFUtils._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** A08：发行时间与评分。核心计算使用DataFrame API，JSON数组由公共读取层from_json解析。 */
object DF_A08_ReleaseDateVsRating {
  def run(m:DataFrame):Vector[Map[String,Any]] = {
    rows(m.filter(col("release_date").isNotNull && rated).select(col("id"),col("title"),date_format(col("release_date"),"yyyy-MM-dd").as("x"),col("vote_average").as("y")).orderBy("id"))
  }
  // 参数：输入CSV（本地或HDFS）、本地结果根目录。IDE中可直接运行。
  def main(args:Array[String]):Unit=ResultExporter.standalone(args,"dataframe","A08")((_:RDD[Movie])=>Vector.empty, run _)
}
