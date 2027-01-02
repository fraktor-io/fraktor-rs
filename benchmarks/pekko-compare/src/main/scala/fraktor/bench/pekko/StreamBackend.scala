// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import java.util.concurrent.BlockingQueue

import scala.concurrent.{ Await, ExecutionContext }
import scala.concurrent.duration.FiniteDuration

import org.apache.pekko.NotUsed
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.{ Attributes, BoundedSourceQueue, Materializer, SystemMaterializer }
import org.apache.pekko.stream.scaladsl.{ Flow, Keep, RunnableGraph, Sink, Source }

/** Apache Pekko's streams on one dispatcher thread, with the graphs of `fraktor_stream_std`. */
final class StreamBackend(timeout: FiniteDuration, stages: Stages = Stages()):
  import StreamBackend.*
  import Workload.*

  val name: String = "pekko_stream_jvm"

  private val system = ActorSystem("CompareStream", config)
  private val materializer: Materializer = SystemMaterializer(system).materializer

  /** Returns what materializes and runs `workload` once. A run sends its tally to `done` and does not block. */
  def prepare(workload: Workload, done: BlockingQueue[StreamTally]): () => Unit =
    val stream = graph(workload, done)
    () => stream.run()(using materializer): Unit

  /** Materializes `count` streams that each take elements from a queue, send them to `seen`, and fold them. */
  def open(count: Int, seen: BlockingQueue[Long], done: BlockingQueue[StreamTally]): Vector[BoundedSourceQueue[Long]] =
    val inspect = Flow[Long].map: value =>
      seen.put(value)
      value
    val stream = Source.queue[Long](Buffer).via(inspect).toMat(fold(done)(_.append(_)))(Keep.left)
    Vector.fill(count)(stream.run()(using materializer))

  def shutdown(): Unit = Await.result(system.terminate(), timeout): Unit

  private def graph(workload: Workload, done: BlockingQueue[StreamTally]): RunnableGraph[NotUsed] =
    // The futures run on the thread of the stream. It is busy while the operator takes one, so that none can have
    // completed by then.
    given ExecutionContext = system.dispatcher
    val elements = Source.fromIterator(() => stages.elements)
    def aggregated(stage: Flow[Long, StreamTally, NotUsed]) =
      val consumer = fold(done)(stages.mergeSlowly).addAttributes(island(AggregateBuffer))
      elements.via(stage.addAttributes(island(Buffer))).to(consumer)
    workload match
      case LinearPipeline      => elements.map(stages.scale).filter(stages.keep).to(fold(done)(_.append(_)))
      case BoundedBackpressure => elements.to(fold(done)(stages.appendSlowly).addAttributes(island(Buffer)))
      case MapAsync            => elements.mapAsync(Parallelism)(stages.transform(_)).to(fold(done)(_.append(_)))
      case MapAsyncUnordered   => elements.mapAsyncUnordered(Parallelism)(stages.transform(_)).to(fold(done)(_.add(_)))
      case Batch               => aggregated(stages.batch)
      case Conflate            => aggregated(stages.conflate)

private object StreamBackend:
  private val config = Backend.config(Some("org.apache.pekko.stream.SystemMaterializer$"))

  /** Folds the stream and sends the tally. */
  private def fold[T](done: BlockingQueue[StreamTally])(absorb: (StreamTally, T) => StreamTally): Sink[T, ?] =
    Flow[T].fold(StreamTally.Zero)(absorb).map(done.put).to(Sink.ignore)

  /** An island of its own, whose input buffer holds `size` elements. */
  private def island(size: Int): Attributes = Attributes.inputBuffer(size, size) and Attributes.asyncBoundary
