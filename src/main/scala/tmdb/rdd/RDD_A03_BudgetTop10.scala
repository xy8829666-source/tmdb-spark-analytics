package tmdb.rdd
import tmdb.common._
import tmdb.common.DFUtils._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** A03：常见预算Top10。核心计算使用RDD转换和行动算子。 */
object RDD_A03_BudgetTop10 {
  def run(m:RDD[Movie]):Vector[Map[String,Any]] = {
    m.filter(x=>x.num(0)>0).map(x=>(x.long(0),1L)).reduceByKey(_+_).sortBy(x=>(-x._2,x._1)).take(10).toVector.map{case(n,c)=>Map("name"->n,"count"->c)}
  }
  // 参数：输入CSV（本地或HDFS）、本地结果根目录。IDE中可直接运行。
  def main(args:Array[String]):Unit=ResultExporter.standalone(args,"rdd","A03")(run _, (_:DataFrame)=>Vector.empty)
}
