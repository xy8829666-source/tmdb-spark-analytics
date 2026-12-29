package tmdb.rdd
import tmdb.common._
import tmdb.common.DFUtils._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** A04：常见时长（数量>100）。核心计算使用RDD转换和行动算子。 */
object RDD_A04_RuntimeDistribution {
  def run(m:RDD[Movie]):Vector[Map[String,Any]] = {
    m.filter(x=>x.num(13)>0).map(x=>(x.num(13),1L)).reduceByKey(_+_).filter(_._2>100).sortBy(x=>(-x._2,x._1)).take(999).toVector.map{case(n,c)=>Map("name"->n,"count"->c)}
  }
  // 参数：输入CSV（本地或HDFS）、本地结果根目录。IDE中可直接运行。
  def main(args:Array[String]):Unit=ResultExporter.standalone(args,"rdd","A04")(run _, (_:DataFrame)=>Vector.empty)
}
