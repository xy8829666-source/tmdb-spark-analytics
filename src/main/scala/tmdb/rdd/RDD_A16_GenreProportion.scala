package tmdb.rdd
import tmdb.common._
import tmdb.common.DFUtils._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** A16：题材总体比例。核心计算使用RDD转换和行动算子。 */
object RDD_A16_GenreProportion {
  def run(m:RDD[Movie]):Vector[Map[String,Any]] = {
    val c=m.flatMap(_.names(1).map(_->1L)).reduceByKey(_+_).cache(); val total=c.values.sum()
    val result=c.sortBy(x=>(-x._2,x._1)).collect().toVector.map{case(n,k)=>Map[String,Any]("name"->n,"count"->k,"share"->(k/total))};c.unpersist();result
  }
  // 参数：输入CSV（本地或HDFS）、本地结果根目录。IDE中可直接运行。
  def main(args:Array[String]):Unit=ResultExporter.standalone(args,"rdd","A16")(run _, (_:DataFrame)=>Vector.empty)
}
