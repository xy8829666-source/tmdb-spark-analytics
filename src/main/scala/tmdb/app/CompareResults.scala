package tmdb.app
import tmdb.common._
import org.json4s._
import org.json4s.jackson.JsonMethods._
import java.nio.file.{Files,Paths}
import java.nio.charset.StandardCharsets.UTF_8
object CompareResults {
  val keys=Seq("metric","id","year","name")
  def read(p:String):JValue=parse(new String(Files.readAllBytes(Paths.get(p)),UTF_8))
  def number(j:JValue):Option[BigDecimal]=j match {case JInt(x)=>Some(BigDecimal(x));case JDouble(x)=>Some(BigDecimal(x));case JDecimal(x)=>Some(x);case _=>None}
  // 按业务键匹配，整数严格相等；浮点绝对误差1e-8或相对误差1e-9。
  def compare(a:JValue,b:JValue,path:String):Vector[String]=(a,b) match {
    case (JInt(x),JInt(y))=>if(x==y)Vector.empty else Vector(s"$path 整数不同: $x / $y")
    case (JObject(x),JObject(y))=>
      val ax=x.toMap;val by=y.toMap
      if(ax.keySet!=by.keySet) Vector(s"$path 字段集合不同") else ax.keys.toVector.sorted.flatMap(k=>compare(ax(k),by(k),s"$path.$k"))
    case (JArray(x),JArray(y))=>
      def key(v:JValue)=keys.filter(k=>(v\k)!=JNothing).map(k=>k+"="+compact(render(v\k))).mkString("|")
      val xm=x.groupBy(key);val ym=y.groupBy(key)
      val ranking=Set("A01","A02","A03","A04","A05","A06","A16")
      if(ranking.contains(path) && x.map(key)!=y.map(key)) return Vector(s"$path 排名顺序不同")
      if(xm.exists(_._2.size!=1) || ym.exists(_._2.size!=1)) Vector(s"$path 业务键重复")
      else if(xm.keySet!=ym.keySet) Vector(s"$path 业务键或行数不同: ${x.size}/${y.size}")
      else xm.keys.toVector.sorted.flatMap(k=>compare(xm(k).head,ym(k).head,s"$path[$k]"))
    case _ if number(a).nonEmpty && number(b).nonEmpty=>
      val x=number(a).get;val y=number(b).get
      if((x-y).abs <= BigDecimal("1e-8").max(x.abs.max(y.abs)*BigDecimal("1e-9")))Vector.empty else Vector(s"$path 数值不同: $x / $y")
    case _=>if(a==b)Vector.empty else Vector(s"$path 值不同: $a / $b")
  }
  def main(args:Array[String]):Unit={
    val dir=args.headOption.getOrElse(Settings.config(Array.empty).output)
    val summary=(1 to 19).map{i=>val id=f"A$i%02d";val diffs=compare(read(s"$dir/rdd/$id.json"),read(s"$dir/dataframe/$id.json"),id);val status=if(diffs.isEmpty)"PASS"else"FAIL";println(s"$id: $status");(id,status,diffs)}
    ResultExporter.write(dir+"/validation/comparison_details.json",summary.map{case(id,st,di)=>Map("id"->id,"status"->st,"differences"->di)})
    Files.write(Paths.get(dir,"validation","comparison_summary.csv"),("analysis,status,difference_count\n"+summary.map{case(id,s,d)=>s"$id,$s,${d.size}"}.mkString("\n")).getBytes(UTF_8))
    require(summary.forall(_._2=="PASS"),"两套结果存在差异，详见comparison_details.json")
  }
}
