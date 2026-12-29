package tmdb.app
import tmdb.common._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{SparkSession,DataFrame}
import org.apache.spark.sql.functions._
import org.json4s._
import org.json4s.jackson.JsonMethods._
import scala.util.Try
object DataAudit {
  def run(s:SparkSession,c:Config,r:RDD[Movie],d:DataFrame):Unit={
    val count=r.count();val dfCount=d.count()
    val fields=CsvLoader.fields
    val missing=fields.indices.map(i=>fields(i)->r.filter(x=>x.text(i).trim.isEmpty).count()).toMap
    val numeric=Seq(0,3,8,12,13,18,19).map{i=>fields(i)->Map("invalid"->r.filter(x=>x.num(i).isNaN).count(),"zero"->r.filter(_.num(i)==0).count(),"negative"->r.filter(_.num(i)<0).count())}.toMap
    val arrays=Seq(1,4,9,10,14).map{i=>fields(i)->Map("empty"->r.filter(x=>Try(parse(x.text(i))).toOption.contains(JArray(Nil))).count(),"invalid"->r.filter(x=>Try(parse(x.text(i))).toOption.forall(v => !v.isInstanceOf[JArray])).count())}.toMap
    // Compare the parsed numeric keys just like the analysis tasks (e.g. 1 and 01).
    val duplicate=r.map(x=>(x.long(3),1L)).reduceByKey(_+_).filter(_._2>1).take(1).toVector
    val genres=r.flatMap(_.names(1)).distinct().count()
    require(count>0 && count==dfCount, "Empty input or row count mismatch")
    require(r.filter(m => m.long(3) <= 0).take(1).isEmpty && duplicate.isEmpty,
      "Expected unique positive IDs and no header")
    val audit=Map("rdd_records"->count,"dataframe_records"->dfCount,"fields"->fields.length,"genres"->genres,"missing"->missing,"numeric"->numeric,"json_arrays"->arrays,"invalid_dates"->r.filter(_.date.isEmpty).count(),"duplicate_ids"->duplicate,"invalid_rating_range"->r.filter(x=>x.num(18)<0 || x.num(18)>10).count())
    ResultExporter.write(c.output+"/validation/data_quality.json",audit)
    d.printSchema();println(audit)
  }
  def main(args:Array[String]):Unit={val c=Settings.config(args);val s=Settings.spark();try run(s,c,CsvLoader.rdd(s,c.input).cache(),CsvLoader.dataframe(s,c.input).cache()) finally s.stop()}
}
