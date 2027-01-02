// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import java.lang.management.ManagementFactory
import java.util.concurrent.ConcurrentLinkedQueue
import javax.management.{ Notification, NotificationEmitter, NotificationListener }
import javax.management.openmbean.CompositeData

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

import com.sun.management.{ GarbageCollectionNotificationInfo, GarbageCollectorMXBean }

/** The garbage collectors that the tail suite compares. */
enum Collector(val id: String):
  case G1 extends Collector("g1gc")
  case Z extends Collector("zgc")

  /** Whether the bean of this name reports pauses. ZGC has other beans for its cycles, during which the application
    * runs. Every bean of G1 reports pauses.
    */
  def pauses(bean: String): Boolean = this match
    case G1 => true
    case Z  => bean.endsWith("Pauses")

object Collector:
  /** The collector whose beans have these names. */
  def of(beans: Seq[String]): Collector =
    val prefixes = Seq("G1 " -> G1, "ZGC " -> Z)
    prefixes
      .collectFirst { case (prefix, collector) if beans.nonEmpty && beans.forall(_.startsWith(prefix)) => collector }
      .getOrElse(throw ScenarioFailure(s"the tail suite knows no collector with the beans ${beans.mkString(", ")}"))

  /** The one that runs in this JVM, whatever its options say. */
  def current(): Collector = of(GcPauses.beans.map(_.getName))

/** A pause, in the time of `System.nanoTime`. */
final case class Pause(start: Long, end: Long)

/** What the collector reports of its pauses from now on, in milliseconds of its own clock. */
private final class PauseReports:
  private val collector = Collector.current()
  private val sources = GcPauses.beans.filter(bean => collector.pauses(bean.getName))
  private val before = sources.map(_.getCollectionCount).sum
  private val reported = ConcurrentLinkedQueue[(Long, Long)]()
  private val listener: NotificationListener = (notification: Notification, _: Any) =>
    if notification.getType == GarbageCollectionNotificationInfo.GARBAGE_COLLECTION_NOTIFICATION then
      val info = GarbageCollectionNotificationInfo.from(notification.getUserData.asInstanceOf[CompositeData]).getGcInfo
      reported.add(info.getStartTime -> info.getEndTime): Unit
  sources.foreach(emitter(_).addNotificationListener(listener, null, null))

  /** Waits until every pause so far has been reported, and returns their starts and ends. */
  def stop(timeout: FiniteDuration): Vector[(Long, Long)] =
    val expected = sources.map(_.getCollectionCount).sum - before
    val deadline = timeout.fromNow
    while reported.size < expected do
      if deadline.isOverdue() then throw ScenarioFailure(s"only ${reported.size} of $expected pauses were reported")
      Thread.sleep(1)
    sources.foreach(emitter(_).removeNotificationListener(listener))
    reported.asScala.toVector

  private def emitter(bean: GarbageCollectorMXBean): NotificationEmitter = bean.asInstanceOf[NotificationEmitter]

/** Converts the clock of the collector to `System.nanoTime`. `origin` is the moment at which it showed 0. */
final class GcClock private (origin: Long):
  def nanos(millis: Long): Long = origin + millis.millis.toNanos

object GcClock:
  private val Rounds = 5

  /** Compares both clocks by collections of known time. The clock of the collector starts some milliseconds after that
    * of `RuntimeMXBean.getUptime`, by a different amount in each process, so that the latter cannot stand in for it.
    */
  def calibrate(timeout: FiniteDuration): GcClock =
    val origins = for _ <- 0 until Rounds yield
      val reports = PauseReports()
      val start = System.nanoTime()
      System.gc()
      val pauses = reports.stop(timeout)
      if pauses.isEmpty then throw ScenarioFailure("System.gc() caused no pause")
      start - pauses.map(_(0)).min.millis.toNanos
    // Each start was rounded down to a millisecond, which makes its origin up to one too late. A delay between the call
    // and the pause makes it too early, and the latest origin is the one with the least delay.
    GcClock(origins.max - GcPauses.Uncertainty)

/** Records the pauses of the garbage collector from its creation to `stop`. */
final class GcPauses(clock: GcClock):
  private val reports = PauseReports()

  /** The pauses, in the order of their start. */
  def stop(timeout: FiniteDuration): Vector[Pause] =
    reports.stop(timeout).map((start, end) => Pause(clock.nanos(start), clock.nanos(end))).sortBy(_.start)

object GcPauses:
  /** Pauses are reported in whole milliseconds. */
  private[pekko] val Uncertainty = 1.milli.toNanos

  private[pekko] def beans: Seq[GarbageCollectorMXBean] =
    ManagementFactory.getGarbageCollectorMXBeans.asScala.toSeq.collect { case bean: GarbageCollectorMXBean => bean }

  /** Whether each interval from `starts(i)` to `ends(i)` may overlap one of `pauses`. `starts` must not fall. */
  def overlapping(starts: Array[Long], ends: Array[Long], pauses: Vector[Pause]): Array[Boolean] =
    val found = Array.fill(starts.length)(false)
    for Pause(start, end) <- pauses do
      // An interval that began long before the pause can still reach into it, so only the later ones are skipped.
      val behind = java.util.Arrays.binarySearch(starts, end + 2 * Uncertainty)
      for index <- 0 until (if behind >= 0 then behind else -behind - 1) do
        if ends(index) >= start - Uncertainty then found(index) = true
    found
