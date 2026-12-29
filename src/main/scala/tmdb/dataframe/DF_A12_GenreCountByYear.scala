package tmdb.dataframe
import tmdb.common._
import tmdb.common.DFUtils._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** A12：1960—2015题材年度数量。核心计算使用DataFrame API，JSON数组由公共读取层from_json解析。 */
object DF_A12_GenreCountByYear {
  def run(m:DataFrame):Vector[Map[String,Any]] = {
    val selected=Set.empty[String]
    val base=m.filter(col("year").between(1960,2015))
    val yearly=explodeNames(base,"genres").groupBy("year","name").count()
    val totals=yearly.groupBy("year").agg(sum("count").as("total"))
    val genres=if(selected.isEmpty) explodeNames(m,"genres").select("name").distinct() else { import m.sparkSession.implicits._; selected.toSeq.toDF("name") }
    val years=m.sparkSession.range(1960,2016).select(col("id").cast("int").as("year"))
    val full=years.crossJoin(genres).join(yearly,Seq("year","name"),"left").na.fill(0L,Seq("count"))
    rows(full.join(totals,Seq("year")).select(col("year"),col("name"),col("count")).orderBy("year","name"))
  }
  // 参数：输入CSV（本地或HDFS）、本地结果根目录。IDE中可直接运行。
  def main(args:Array[String]):Unit=ResultExporter.standalone(args,"dataframe","A12")((_:RDD[Movie])=>Vector.empty, run _)
}
