// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import scala.concurrent.{ ExecutionContext, Future }

import org.apache.pekko.NotUsed
import org.apache.pekko.stream.scaladsl.Flow

/** What the consumer of a stream has received: items (elements or aggregates), the elements of the source in them, and
  * a checksum.
  */
final case class StreamTally(items: Long, elements: Long, checksum: Long):

  /** Takes in one element. The checksum depends on the order. */
  def append(value: Long): StreamTally = StreamTally(items + 1, elements + 1, checksum * 31 + value + 1)

  /** Takes in one element. The checksum does not depend on the order. */
  def add(value: Long): StreamTally = StreamTally(items + 1, elements + 1, checksum + value)

object StreamTally:
  val Zero: StreamTally = StreamTally(0, 0, 0)

/** The workloads of `benchmarks/stream-compare/benches/stream_compare/protocol.rs`, with the same parameters. */
enum Workload(val id: String):
  case LinearPipeline extends Workload("linear_pipeline")
  case BoundedBackpressure extends Workload("bounded_backpressure")
  case MapAsync extends Workload("map_async")
  case MapAsyncUnordered extends Workload("map_async_unordered")
  case Batch extends Workload("batch")
  case Conflate extends Workload("conflate")

  private def expected: StreamTally =
    val elements = (0L until Workload.Elements).view
    this match
      case LinearPipeline      => elements.map(_ * 3).filter(_ % 2 == 0).foldLeft(StreamTally.Zero)(_.append(_))
      case BoundedBackpressure =>
        elements.foldLeft(StreamTally.Zero): (tally, value) =>
          val next = tally.append(value)
          next.copy(checksum = Workload.work(next.checksum))
      case MapAsync          => elements.map(_ * 3).foldLeft(StreamTally.Zero)(_.append(_))
      case MapAsyncUnordered => elements.map(_ * 3).foldLeft(StreamTally.Zero)(_.add(_))
      case Batch | Conflate  => elements.foldLeft(StreamTally.Zero)(_.add(_))

  /** Returns the check of what one run reported. It throws when an element was lost, repeated, changed or out of order,
    * and when `Batch` or `Conflate` aggregated nothing or too much.
    */
  def check: StreamTally => Unit =
    val expected = this.expected
    val (fewest, most) = this match
      case Batch    => (Math.ceilDiv(Workload.Elements, Workload.BatchMax).toLong, Workload.Elements - 1L)
      case Conflate => (1L, Workload.Elements - 1L)
      case _        => (expected.items, expected.items)
    tally =>
      if tally.copy(items = expected.items) != expected then
        throw ScenarioFailure(s"$id: received $tally instead of $expected")
      if tally.items < fewest || tally.items > most then
        throw ScenarioFailure(s"$id: ${tally.items} items, not $fewest to $most")

object Workload:
  /** Elements per run of a workload. */
  val Elements = 10_000

  /** Elements an asynchronous boundary holds. */
  val Buffer = 64

  /** Aggregates that wait for the slow consumer of `Batch` and `Conflate`. */
  val AggregateBuffer = 1

  /** Futures of a `mapAsync` operator that are in flight at a time. */
  val Parallelism = 8

  /** Elements an aggregate of `Batch` holds at most. */
  val BatchMax = 32

  /** The work of the slow consumer for each item it receives. `>>>` shifts as `>>` does for the `u64` of Rust. */
  def work(checksum: Long): Long =
    var value = checksum
    var round = 0
    while round < 256 do
      value ^= value << 13
      value ^= value >>> 7
      value ^= value << 17
      round += 1
    value

/** What the operators of every workload do to the elements. */
class Stages:
  /** Takes up the work whose result no tally holds, so that the JIT compiler cannot remove it. */
  var discarded = 0L

  def elements: Iterator[Long] = Iterator.tabulate(Workload.Elements)(_.toLong)

  def scale(value: Long): Long = value * 3

  def keep(value: Long): Boolean = value % 2 == 0

  /** Completes on `executor` and never at once: a completed future would take the shortcut of `mapAsync`. */
  def transform(value: Long)(using executor: ExecutionContext): Future[Long] = Future(scale(value))

  def appendSlowly(tally: StreamTally, value: Long): StreamTally =
    val next = tally.append(value)
    StreamTally(next.items, next.elements, Workload.work(next.checksum))

  def seed(value: Long): StreamTally = StreamTally.Zero.add(value)

  /** Aggregates of up to `BatchMax` elements while the consumer is busy, then backpressure. */
  def batch: Flow[Long, StreamTally, NotUsed] = Flow[Long].batch(Workload.BatchMax, seed)(_.add(_))

  /** Aggregates without a limit while the consumer is busy, and never backpressure. */
  def conflate: Flow[Long, StreamTally, NotUsed] = Flow[Long].conflateWithSeed(seed)(_.add(_))

  /** Takes in one aggregate. */
  def mergeSlowly(tally: StreamTally, aggregate: StreamTally): StreamTally =
    discarded ^= Workload.work(aggregate.checksum)
    StreamTally(tally.items + 1, tally.elements + aggregate.elements, tally.checksum + aggregate.checksum)
