package tmdb.rdd
import tmdb.common._
import tmdb.common.DFUtils._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** A14：2005—2015题材占比（上升候选）。核心计算使用RDD转换和行动算子。 */
object RDD_A14_RisingGenreShare {
  def run(m:RDD[Movie]):Vector[Map[String,Any]] = {
    val selected=Set("Horror","Music","Documentary","Science Fiction","Animation","Thriller")
    val yearly=m.filter(x=>x.year>=2005 && x.year<=2015).flatMap(x=>x.names(1).map(n=>((x.year,n),1L))).reduceByKey(_+_).cache()
    val totals=yearly.map{case((y,n),c)=>(y,c)}.reduceByKey(_+_)
    val genres=if(selected.isEmpty) m.flatMap(_.names(1)).distinct().collect().toVector.sorted else selected.toVector.sorted
    val grid=m.sparkContext.parallelize((for(y<-2005 to 2015;n<-genres)yield((y,n),0L)))
    val full=grid.leftOuterJoin(yearly).map{case((y,n),(_,v))=>(y,(n,v.getOrElse(0L)))}
    val series=full.join(totals).map{case(y,((n,c),t))=>Map[String,Any]("year"->y,"name"->n,"count"->c,"share"->(c.toDouble/t))}.cache()
    // 对年份中心化后用RDD聚合计算最小二乘斜率，避免大年份平方的数值抵消。
    val stats=series.map{x=>val y=x("year").toString.toDouble-2000.0;val v=x("share").toString.toDouble;(x("name").toString,(1L,y,v,y*v,y*y))}.reduceByKey((a,b)=>(a._1+b._1,a._2+b._2,a._3+b._3,a._4+b._4,a._5+b._5))
    val slopes=stats.mapValues{case(n,sx,sy,sxy,sxx)=>
      val denominator = n*sxx - sx*sx
      if (n < 2 || denominator == 0.0) null
      else Double.box((n*sxy-sx*sy)/denominator)
    }
    val result=series.map(x=>(x("name").toString,x)).join(slopes).map{case(_, (x,slope))=>x+("slope"->slope)}.collect().toVector.sortBy(x=>(x("year").asInstanceOf[Int],x("name").toString))
    series.unpersist()
    yearly.unpersist();result
  }
  // 参数：输入CSV（本地或HDFS）、本地结果根目录。IDE中可直接运行。
  def main(args:Array[String]):Unit=ResultExporter.standalone(args,"rdd","A14")(run _, (_:DataFrame)=>Vector.empty)
}
