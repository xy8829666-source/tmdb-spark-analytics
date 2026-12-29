package tmdb.dataframe
import tmdb.common._
import tmdb.common.DFUtils._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** A14：2005—2015题材占比（上升候选）。核心计算使用DataFrame API，JSON数组由公共读取层from_json解析。 */
object DF_A14_RisingGenreShare {
  def run(m:DataFrame):Vector[Map[String,Any]] = {
    val selected=Set("Horror","Music","Documentary","Science Fiction","Animation","Thriller")
    val base=m.filter(col("year").between(2005,2015))
    val yearly=explodeNames(base,"genres").groupBy("year","name").count()
    val totals=yearly.groupBy("year").agg(sum("count").as("total"))
    val genres=if(selected.isEmpty) explodeNames(m,"genres").select("name").distinct() else { import m.sparkSession.implicits._; selected.toSeq.toDF("name") }
    val years=m.sparkSession.range(2005,2016).select(col("id").cast("int").as("year"))
    val full=years.crossJoin(genres).join(yearly,Seq("year","name"),"left").na.fill(0L,Seq("count"))
    val series=full.join(totals,Seq("year")).select(col("year"),col("name"),col("count"), (col("count")/col("total")).as("share"))
    // DataFrame 原生回归聚合，与RDD实现独立计算增长斜率。
    val slopes=series.groupBy("name").agg(regr_slope(col("share").cast("double"),col("year").cast("double")).as("slope"))
    rows(series.join(slopes,Seq("name")).orderBy("year","name"))
  }
  // 参数：输入CSV（本地或HDFS）、本地结果根目录。IDE中可直接运行。
  def main(args:Array[String]):Unit=ResultExporter.standalone(args,"dataframe","A14")((_:RDD[Movie])=>Vector.empty, run _)
}
