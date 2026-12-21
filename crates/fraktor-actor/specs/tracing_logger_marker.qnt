// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// The fields a log event becomes in the logger that hands the event stream's
// log events to a backend (#1354; crates/fraktor-actor/src/adaptor/tracing_logger.rs,
// `TracingLogger::log`).
//
// Written from Pekko v2.0.0 alone: `Slf4jLogger.withMdc`
// (slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:137-152)
// puts the properties of the event's `LogMarker` in the MDC first, then
// `pekkoSource`, `sourceThread`, `pekkoTimestamp`, `sourceActorSystem`,
// `pekkoAddress` and `pekkoUid`, then the event's own MDC; each later put of a
// name replaces the earlier one. The marker's name goes to SLF4J as the marker
// (`markerIfPresent`), apart from the MDC.
// `LogMarker(name, properties)` is in actor/src/main/scala/org/apache/pekko/
// event/Logging.scala:1700-1721, and the case "log info with marker and
// properties" is Slf4jLoggerSpec.scala:143-152.
//
// `emitted` is what an observer of the backend sees, in order: per event,
// the marker's name ("" for none) and the MDC as a map from name to text.
// Each action logs one fixed event; the run logs them in a fixed order.
module tracing_logger_marker {
  type Emitted = { marker: str, mdc: str -> str }

  pure val SOURCE = "replay"
  pure val THREAD = "thread"
  pure val TIMESTAMP = "timestamp"
  pure val SYSTEM = "TracingLoggerMarkerReplay"
  pure val ADDRESS = "fraktor://TracingLoggerMarkerReplay"
  // The system's uid is drawn at random when the system starts
  // (`ActorSystem.scala:807-810`); the replay writes it as this text.
  pure val UID = "uid"
  pure val NONE: str -> str = Map()

  var emitted: List[Emitted]

  // `withMdc`: the marker's properties, then the logger's six names, then
  // the event's MDC, a later put of a name replacing an earlier one.
  pure def overlay(base: str -> str, top: str -> str): str -> str =
    top.keys().fold(base, (acc, name) => acc.put(name, top.get(name)))

  pure def withMdc(properties: str -> str, context: str -> str): str -> str =
    val first = properties
    val withOrigin = first.put("pekkoSource", SOURCE)
      .put("sourceThread", THREAD)
      .put("pekkoTimestamp", TIMESTAMP)
    val named = withOrigin
      .put("sourceActorSystem", SYSTEM)
      .put("pekkoAddress", ADDRESS)
      .put("pekkoUid", UID)
    overlay(named, context)

  action log(marker: str, properties: str -> str, context: str -> str): bool =
    emitted' = emitted.append({ marker: marker, mdc: withMdc(properties, context) })

  action init = emitted' = []

  // Slf4jLoggerSpec.scala:143-152: `LogMarker("testMarker", Map("p1" -> 1, "p2" -> "B"))`.
  action logWithProperties = log("testMarker", Map("p1" -> "1", "p2" -> "B"), NONE)

  // `LogMarker.Security` has no properties.
  action logSecurity = log("SECURITY", NONE, NONE)

  // A property named like one of the logger's names is replaced by it.
  action logOverlappingProperty = log(
    "overlap",
    Map(
      "pekkoSource" -> "fromMarker",
      "sourceThread" -> "fromMarker",
      "pekkoTimestamp" -> "fromMarker",
      "p3" -> "C",
    ),
    NONE,
  )

  // An event without a marker, with its own MDC.
  action logPlainWithContext = log("", NONE, Map("ticket" -> "T-1"))

  action step = any { logWithProperties, logSecurity, logOverlappingProperty, logPlainWithContext }

  // `mdc` has `name` with `text`.
  pure def carries(mdc: str -> str, name: str, text: str): bool = mdc.keys().contains(name) and mdc.get(name) == text

  // The logger's six names always carry the logger's values, and every
  // property of a marker that is not one of those names is a field.
  val invariant = emitted.indices().forall(i => all {
    carries(emitted[i].mdc, "pekkoSource", SOURCE),
    carries(emitted[i].mdc, "sourceThread", THREAD),
    carries(emitted[i].mdc, "pekkoTimestamp", TIMESTAMP),
    carries(emitted[i].mdc, "sourceActorSystem", SYSTEM),
    carries(emitted[i].mdc, "pekkoAddress", ADDRESS),
    carries(emitted[i].mdc, "pekkoUid", UID),
    emitted[i].marker == "testMarker" implies (carries(emitted[i].mdc, "p1", "1") and carries(emitted[i].mdc, "p2", "B")),
    emitted[i].marker == "overlap" implies carries(emitted[i].mdc, "p3", "C"),
  })

  val logged = Map(
    "pekkoSource" -> SOURCE,
    "sourceThread" -> THREAD,
    "pekkoTimestamp" -> TIMESTAMP,
    "sourceActorSystem" -> SYSTEM,
    "pekkoAddress" -> ADDRESS,
    "pekkoUid" -> UID,
  )

  run markerPropertiesTest = init.then(logWithProperties).then(logSecurity).then(logOverlappingProperty)
    .then(logPlainWithContext)
    .expect(emitted == [
      { marker: "testMarker", mdc: logged.put("p1", "1").put("p2", "B") },
      { marker: "SECURITY", mdc: logged },
      { marker: "overlap", mdc: logged.put("p3", "C") },
      { marker: "", mdc: logged.put("ticket", "T-1") },
    ] and invariant)
}
