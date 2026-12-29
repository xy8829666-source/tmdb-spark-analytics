package tmdb.rdd
import tmdb.common._
import tmdb.common.DFUtils._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** A12：1960—2015题材年度数量。核心计算使用RDD转换和行动算子。 */
object RDD_A12_GenreCountByYear {
  def run(m:RDD[Movie]):Vector[Map[String,Any]] = {
    val selected=Set.empty[String]
    val yearly=m.filter(x=>x.year>=1960 && x.year<=2015).flatMap(x=>x.names(1).map(n=>((x.year,n),1L))).reduceByKey(_+_).cache()
    val totals=yearly.map{case((y,n),c)=>(y,c)}.reduceByKey(_+_)
    val genres=if(selected.isEmpty) m.flatMap(_.names(1)).distinct().collect().toVector.sorted else selected.toVector.sorted
    val grid=m.sparkContext.parallelize((for(y<-1960 to 2015;n<-genres)yield((y,n),0L)))
    val full=grid.leftOuterJoin(yearly).map{case((y,n),(_,v))=>(y,(n,v.getOrElse(0L)))}
    val result=full.join(totals).map{case(y,((n,c),t))=>Map[String,Any]("year"->y,"name"->n,"count"->c)}.collect().toVector.sortBy(x=>(x("year").asInstanceOf[Int],x("name").toString))
    yearly.unpersist();result
  }
  // 参数：输入CSV（本地或HDFS）、本地结果根目录。IDE中可直接运行。
  def main(args:Array[String]):Unit=ResultExporter.standalone(args,"rdd","A12")(run _, (_:DataFrame)=>Vector.empty)
}
