package tmdb.rdd
import tmdb.common._
import tmdb.common.DFUtils._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** A10：公司平均分与电影数量。核心计算使用RDD转换和行动算子。 */
object RDD_A10_CompanyRatingVsCount {
  def run(m:RDD[Movie]):Vector[Map[String,Any]] = {
    m.filter(_.rated).flatMap(x=>x.names(9).map(_->(x.num(18),1L))).reduceByKey((a,b)=>(a._1+b._1,a._2+b._2)).sortBy(_._1).collect().toVector.map{case(n,(s,c))=>Map("name"->n,"count"->c,"average"->(s/c))}
  }
  // 参数：输入CSV（本地或HDFS）、本地结果根目录。IDE中可直接运行。
  def main(args:Array[String]):Unit=ResultExporter.standalone(args,"rdd","A10")(run _, (_:DataFrame)=>Vector.empty)
}
