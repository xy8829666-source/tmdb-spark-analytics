package tmdb.rdd
import tmdb.common._
import tmdb.common.DFUtils._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** A17：票房相关性。核心计算使用RDD转换和行动算子。 */
object RDD_A17_RevenueCorrelation {
  def run(m:RDD[Movie]):Vector[Map[String,Any]] = {
    Vector((8,"popularity"),(19,"vote_count"),(0,"budget")).flatMap{case(i,metric)=>
      val points=m.filter(x=>x.num(12)>0 && x.num(i)>0).map(x=>(x.long(3),x.text(17),x.num(i),x.num(12))).cache()
      // 每组独立筛选，用中心化二阶矩计算 Pearson，避免大数相减损失精度。
      val sums=points.map(x=>(1L,x._3,x._4)).fold((0L,0.0,0.0))((a,b)=>(a._1+b._1,a._2+b._2,a._3+b._3))
      val mx=sums._2/sums._1; val my=sums._3/sums._1
      val moments=points.map{x=>val dx=x._3-mx;val dy=x._4-my;(dx*dy,dx*dx,dy*dy)}.fold((0.0,0.0,0.0))((a,b)=>(a._1+b._1,a._2+b._2,a._3+b._3))
      val corr=if(sums._1<2 || moments._2==0 || moments._3==0) null else Double.box(moments._1/math.sqrt(moments._2*moments._3))
      val result=points.sortBy(_._1).collect().toVector.map{case(id,t,x,y)=>Map[String,Any]("metric"->metric,"id"->id,"title"->t,"x"->x,"y"->y,"pearson"->corr,"n"->sums._1)}
      points.unpersist();result
    }
  }
  // 参数：输入CSV（本地或HDFS）、本地结果根目录。IDE中可直接运行。
  def main(args:Array[String]):Unit=ResultExporter.standalone(args,"rdd","A17")(run _, (_:DataFrame)=>Vector.empty)
}
