package tmdb.rdd
import tmdb.common._
import tmdb.common.DFUtils._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** A11：预算与营收。核心计算使用RDD转换和行动算子。 */
object RDD_A11_BudgetVsRevenue {
  def run(m:RDD[Movie]):Vector[Map[String,Any]] = {
    m.filter(x=>x.num(0)>0 && x.num(12)>0).sortBy(_.long(3)).collect().toVector.map(x=>Map("id"->x.long(3),"title"->x.text(17),"x"->x.num(0),"y"->x.num(12)))
  }
  // 参数：输入CSV（本地或HDFS）、本地结果根目录。IDE中可直接运行。
  def main(args:Array[String]):Unit=ResultExporter.standalone(args,"rdd","A11")(run _, (_:DataFrame)=>Vector.empty)
}
