package tmdb.app
import tmdb.common._
import org.json4s._
import org.json4s.jackson.JsonMethods._
import java.nio.file.{Files,Paths}
import java.nio.charset.StandardCharsets.UTF_8
object DashboardBuilder {
  def main(args:Array[String]):Unit={
    val dir=Paths.get(args.headOption.getOrElse(Settings.config(Array.empty).output)).toAbsolutePath
    def read(p:String)=CompareResults.read(dir.resolve(p).toString)
    val payload=JObject(List("rdd","dataframe").map(mode=>mode->JObject((1 to 19).toList.map(i=>{val id=f"A$i%02d";id->read(s"$mode/$id.json")}))):::List("quality"->read("validation/data_quality.json"),"validation"->read("validation/comparison_details.json")))
    // 转义HTML敏感字符，防止标题中的 </script> 提前终止JSON脚本。
    val json=compact(render(payload)).replace("<","\\u003c").replace(">","\\u003e").replace("&","\\u0026").replace("\u2028","\\u2028").replace("\u2029","\\u2029")
    val in=getClass.getResourceAsStream("/tmdb-dashboard.html");val template=try scala.io.Source.fromInputStream(in,"UTF-8").mkString finally in.close()
    val dest=dir.getParent.resolve("visualization/index.html");Files.createDirectories(dest.getParent)
    val assets=dest.getParent.resolve("assets");Files.createDirectories(assets)
    // Keep third-party bundles out of the source tree. Optional local npm dependency.
    val library=Paths.get("node_modules","echarts","dist","echarts.min.js")
    if(Files.isRegularFile(library))
      Files.copy(library,assets.resolve("echarts.min.js"),java.nio.file.StandardCopyOption.REPLACE_EXISTING)
    else System.err.println("Charts require local echarts. See README. JSON and comparison outputs are complete.")
    Files.write(dest,template.replace("__PAYLOAD__",json).getBytes(UTF_8));println("离线可视化："+dest)
  }
}
