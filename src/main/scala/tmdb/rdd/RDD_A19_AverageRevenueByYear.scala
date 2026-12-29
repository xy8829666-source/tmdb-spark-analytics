package tmdb.rdd
import tmdb.common._
import tmdb.common.DFUtils._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** A19：年度平均票房。核心计算使用RDD转换和行动算子。 */
object RDD_A19_AverageRevenueByYear {
  def run(m:RDD[Movie]):Vector[Map[String,Any]] = {
    m.filter(x=>x.num(12)>0 && x.year>=1960 && x.year<=2015).flatMap(x=>Vector((x.year,(x.num(12),1L)))).reduceByKey((a,b)=>(a._1+b._1,a._2+b._2)).sortBy(_._1).collect().toVector.map{case(n,(s,c))=>Map("year"->n,"count"->c,"average"->(s/c))}
  }
  // 参数：输入CSV（本地或HDFS）、本地结果根目录。IDE中可直接运行。
  def main(args:Array[String]):Unit=ResultExporter.standalone(args,"rdd","A19")(run _, (_:DataFrame)=>Vector.empty)
}
