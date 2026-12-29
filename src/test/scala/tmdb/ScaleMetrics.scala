package tmdb

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths, StandardOpenOption}

import org.apache.spark.Success
import org.apache.spark.scheduler.{SparkListener, SparkListenerApplicationEnd, SparkListenerTaskEnd}

/** Opt-in listener for the local scale experiment. No task payloads or user details. */
final class ScaleMetrics extends SparkListener {
  private var completed = 0L
  private var incomplete = 0L
  private var bytesRead = 0L
  private var bytesWritten = 0L

  override def onTaskEnd(event: SparkListenerTaskEnd): Unit = {
    val metrics = event.taskMetrics
    if (event.reason == Success && metrics != null) {
      completed += 1
      bytesRead += metrics.shuffleReadMetrics.totalBytesRead
      bytesWritten += metrics.shuffleWriteMetrics.bytesWritten
    } else {
      incomplete += 1
    }
  }

  override def onApplicationEnd(event: SparkListenerApplicationEnd): Unit = {
    val path = Paths.get(sys.props("tmdb.metrics"))
    val summary = s"$completed,$incomplete,$bytesRead,$bytesWritten\n"
    Files.write(path, summary.getBytes(UTF_8), StandardOpenOption.CREATE_NEW)
  }
}
