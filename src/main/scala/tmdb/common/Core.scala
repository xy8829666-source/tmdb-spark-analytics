package tmdb.common

import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._
import org.apache.spark.rdd.RDD
import com.univocity.parsers.csv.{CsvParser,CsvParserSettings}
import org.json4s._
import org.json4s.jackson.JsonMethods._
import java.nio.file.{Files,Paths}
import java.nio.charset.StandardCharsets.UTF_8
import scala.util.Try
import scala.collection.JavaConverters._

// 公共层仅负责读取、类型转换和输出；两套分析独立执行 Spark 算子。
case class Movie(v: Vector[String]) extends Serializable {
  def text(i:Int):String = Option(v(i)).getOrElse("")
  def num(i:Int):Double = Try(text(i).toDouble).filter(x => !x.isNaN && !x.isInfinity).getOrElse(Double.NaN)
  def long(i:Int):Long = Try(text(i).toLong).getOrElse(-1L)
  def names(i:Int):Vector[String] = JsonParser.names(text(i))
  def date:String = Try(java.time.LocalDate.parse(text(11)).toString).getOrElse("")
  def year:Int = if(date.isEmpty) 0 else date.take(4).toInt
  def rated:Boolean = long(19)>100 && num(18)>=0 && num(18)<=10
}
object JsonParser {
  def names(s:String):Vector[String] = Try(parse(s)).toOption.toVector.flatMap {
    case JArray(xs) => xs.flatMap(x => (x \ "name") match { case JString(n) if n.trim.nonEmpty => Some(n); case _ => None })
    case _ => Nil
  }.distinct
}
object CsvLoader {
  val fields="budget,genres,homepage,id,keywords,original_language,original_title,overview,popularity,production_companies,production_countries,release_date,revenue,runtime,spoken_languages,status,tagline,title,vote_average,vote_count".split(",")
  def rdd(s:SparkSession,path:String):RDD[Movie] = s.sparkContext.wholeTextFiles(path).flatMap { case (_,content) =>
    val cfg=new CsvParserSettings; cfg.getFormat.setQuote('"'); cfg.getFormat.setQuoteEscape('"'); cfg.setMaxCharsPerColumn(1000000); cfg.setLineSeparatorDetectionEnabled(true)
    // 按完整文件解析，兼容带引号的逗号、双引号及跨行字段。
    val rows=new CsvParser(cfg).parseAll(new java.io.StringReader(content)).asScala
    rows.map { row => require(row.length==20,s"CSV字段数异常: ${row.length}"); Movie(row.toVector) }
  }
  def raw(s:SparkSession,path:String):DataFrame = s.read.schema(StructType(fields.map(StructField(_,StringType,true))))
    .option("header","false").option("quote","\"").option("escape","\"").option("multiLine","true")
    .option("mode","FAILFAST").option("encoding","UTF-8").csv(path)
  def dataframe(s:SparkSession,path:String):DataFrame = {
    var d=raw(s,path)
    for(f<-Seq("budget","revenue","id","vote_count")) d=d.withColumn(f,col(f).cast(LongType))
    for(f<-Seq("popularity","vote_average","runtime")) d=d.withColumn(f,col(f).cast(DoubleType))
    val validDate=udf((v:String)=>Try(java.time.LocalDate.parse(v).toString).toOption.orNull)
    d=d.withColumn("release_date",to_date(validDate(col("release_date")))).withColumn("year",year(col("release_date")))
    val arr=ArrayType(new StructType().add("name",StringType))
    for(f<-Seq("genres","keywords","production_companies","spoken_languages"))
      d=d.withColumn(f,array_distinct(transform(filter(from_json(col(f),arr),x=>x.getField("name").isNotNull && length(trim(x.getField("name")))>0),x=>x.getField("name"))))
    d
  }
}
object DFUtils {
  def valid(f:String)=col(f).isNotNull && !isnan(col(f)) && abs(col(f))<lit(Double.PositiveInfinity)
  def isPositive(f:String)=valid(f) && col(f)>0
  def rated=col("vote_count")>100 && valid("vote_average") && col("vote_average").between(0,10)
  def explodeNames(d:DataFrame,f:String)=d.withColumn("name",explode(col(f)))
  def rows(d:DataFrame):Vector[Map[String,Any]]=d.collect().toVector.map(r=>d.columns.zip(r.toSeq).toMap)
}
case class Config(input:String,output:String)
object Settings {
  def config(args:Array[String]):Config = {
    val input=args.headOption.getOrElse(sys.props.getOrElse("tmdb.input","data/sample.csv"))
    val output=args.lift(1).getOrElse(sys.props.getOrElse("tmdb.output","output/results"))
    Config(input,output)
  }
  def spark():SparkSession={
    val s=SparkSession.builder.appName("TMDB dual pipeline").master(sys.props.getOrElse("tmdb.master","local[2]"))
      .config("spark.sql.shuffle.partitions","4").config("spark.sql.ansi.enabled","false").config("spark.sql.session.timeZone","UTC")
      .config("spark.ui.enabled","false").getOrCreate(); s.sparkContext.setLogLevel("ERROR"); s
  }
}
object ResultExporter {
  implicit val formats:Formats=DefaultFormats
  def write(path:String,value:Any):Unit={val p=Paths.get(path); Files.createDirectories(p.getParent); Files.write(p,pretty(render(Extraction.decompose(value))).getBytes(UTF_8))}
  def output(dir:String,mode:String,id:String,rows:Vector[Map[String,Any]]):Unit={
    write(s"$dir/$mode/$id.json",rows); println(s"$mode $id: ${rows.size}条结果"); rows.take(8).foreach(println)
  }
  def standalone(args:Array[String],mode:String,id:String)(r:RDD[Movie]=>Vector[Map[String,Any]],d:DataFrame=>Vector[Map[String,Any]]):Unit={
    val c=Settings.config(args);val s=Settings.spark();try { val rows=if(mode=="rdd")r(CsvLoader.rdd(s,c.input)) else d(CsvLoader.dataframe(s,c.input));output(c.output,mode,id,rows) } finally s.stop()
  }
}
