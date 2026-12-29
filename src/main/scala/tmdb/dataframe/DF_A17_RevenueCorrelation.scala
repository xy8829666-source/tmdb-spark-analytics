package tmdb.dataframe
import tmdb.common._
import tmdb.common.DFUtils._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** A17：票房相关性。核心计算使用DataFrame API，JSON数组由公共读取层from_json解析。 */
object DF_A17_RevenueCorrelation {
  def run(m:DataFrame):Vector[Map[String,Any]] = {
    Vector("popularity","vote_count","budget").flatMap{metric=>
      val p=m.filter(isPositive("revenue") && isPositive(metric)).select(col("id"),col("title"),col(metric).cast("double").as("x"),col("revenue").cast("double").as("y"))
      val stats=p.agg(corr("x","y").as("pearson"),count(lit(1)).as("n"))
      rows(p.crossJoin(stats).withColumn("metric",lit(metric)).orderBy("id"))
    }
  }
  // 参数：输入CSV（本地或HDFS）、本地结果根目录。IDE中可直接运行。
  def main(args:Array[String]):Unit=ResultExporter.standalone(args,"dataframe","A17")((_:RDD[Movie])=>Vector.empty, run _)
}
