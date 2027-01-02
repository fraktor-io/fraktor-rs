// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import java.lang.foreign.{ Arena, FunctionDescriptor, Linker, ValueLayout }
import java.lang.management.{ ManagementFactory, MemoryType }

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

import com.sun.management.GarbageCollectorMXBean

/** What the operating system has charged to this process, from `getrusage(2)` as in `benchmarks/actor-compare`. */
final case class ProcessUsage(user: FiniteDuration, system: FiniteDuration, maxRssKib: Long)

object ProcessUsage:
  // `ru_maxrss` is in KiB on Linux and in bytes on macOS.
  private val maxRssUnitsPerKib = if System.getProperty("os.name").startsWith("Mac") then 1024L else 1L

  private val getrusage =
    val linker = Linker.nativeLinker()
    linker.downcallHandle(
      linker.defaultLookup().find("getrusage").orElseThrow(),
      FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.ADDRESS),
    )

  def read(): ProcessUsage =
    val arena = Arena.ofConfined()
    try
      // `struct rusage` of 64-bit Linux and macOS: two `timeval` of 16 bytes, `ru_maxrss` and 13 counters.
      val usage = arena.allocate(16 + 16 + 8 * 14, 8)
      val status = getrusage.invokeWithArguments(Int.box(0), usage)
      if status != 0 then throw IllegalStateException(s"getrusage returned $status")
      def time(offset: Long) =
        usage.get(ValueLayout.JAVA_LONG, offset).seconds + usage.get(ValueLayout.JAVA_INT, offset + 8).micros
      ProcessUsage(time(0), time(16), usage.get(ValueLayout.JAVA_LONG, 32) / maxRssUnitsPerKib)
    finally arena.close()

/** Totals of the JIT compiler and the garbage collectors since the JVM started. */
final case class JvmTotals(compiling: FiniteDuration, gcCount: Long, gcTime: FiniteDuration)

object JvmTotals:
  private val compiler = ManagementFactory.getCompilationMXBean
  private val collectors = ManagementFactory.getGarbageCollectorMXBeans.asScala.toSeq
  private val heapPools =
    ManagementFactory.getMemoryPoolMXBeans.asScala.filter(_.getType == MemoryType.HEAP).map(_.getName).toSet

  val collectorNames: String = collectors.map(_.getName).mkString(", ")

  def read(): JvmTotals =
    JvmTotals(
      compiler.getTotalCompilationTime.millis,
      collectors.map(_.getCollectionCount).sum,
      collectors.map(_.getCollectionTime).sum.millis,
    )

  /** The heap in use after the latest collection. */
  def heapAfterGc(): Option[Long] =
    collectors
      .collect { case collector: GarbageCollectorMXBean => Option(collector.getLastGcInfo) }
      .flatten
      .maxByOption(_.getEndTime)
      .map(_.getMemoryUsageAfterGc.asScala.collect { case (pool, usage) if heapPools(pool) => usage.getUsed }.sum)
