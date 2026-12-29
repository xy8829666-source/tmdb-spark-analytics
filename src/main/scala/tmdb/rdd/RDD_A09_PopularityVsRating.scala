package tmdb.rdd
import tmdb.common._
import tmdb.common.DFUtils._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** A09：流行度与评分。核心计算使用RDD转换和行动算子。 */
object RDD_A09_PopularityVsRating {
  def run(m:RDD[Movie]):Vector[Map[String,Any]] = {
    m.filter(x=>x.num(8)>0 && x.rated).sortBy(_.long(3)).collect().toVector.map(x=>Map("id"->x.long(3),"title"->x.text(17),"x"->x.num(8),"y"->x.num(18)))
  }
  // 参数：输入CSV（本地或HDFS）、本地结果根目录。IDE中可直接运行。
  def main(args:Array[String]):Unit=ResultExporter.standalone(args,"rdd","A09")(run _, (_:DataFrame)=>Vector.empty)
}
