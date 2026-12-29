package tmdb.app
import org.json4s.jackson.JsonMethods._
object VerifyComparison {
  def main(args:Array[String]):Unit={
    def diff(a:String,b:String)=CompareResults.compare(parse(a),parse(b),"test")
    assert(diff("1","2").nonEmpty)
    assert(diff("1.0","1.0000000001").isEmpty)
    assert(diff("1.0","1.01").nonEmpty)
    assert(diff("[{\"id\":1},{\"id\":2}]","[{\"id\":2},{\"id\":1}]").isEmpty)
    assert(diff("[{\"id\":1}]","[]").nonEmpty)
    assert(diff("[{\"id\":1},{\"id\":1}]","[{\"id\":1}]").nonEmpty)
    val left=parse("""[{"name":"A","count":2},{"name":"B","count":1}]""")
    val right=parse("""[{"name":"B","count":1},{"name":"A","count":2}]""")
    assert(CompareResults.compare(left,right,"A01").nonEmpty)
    assert(CompareResults.compare(left,right,"A18").isEmpty)
    println("PASS：整数差异、浮点容差、业务键乱序、缺行及重复键检测")
  }
}
