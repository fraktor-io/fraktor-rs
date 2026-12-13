#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Scan Apache Pekko stream main sources for actor dependencies."""

from __future__ import annotations

import collections
import json
import os
import pathlib
import re
import sys

from stream_inventory_specs import git_ls_tree, git_resolve_commit, git_show_text

DEP_CATEGORIES: list[tuple[str, str, list[re.Pattern[str]]]] = [
    (
        "materializer_actor_system",
        "Materializer と ActorSystem / ExtendedActorSystem / ClassicActorSystemProvider / Extension",
        [
            re.compile(r"\bExtendedActorSystem\b"),
            re.compile(r"\bClassicActorSystemProvider\b"),
            re.compile(r"\bExtensionId(?:Provider)?\b"),
            re.compile(r"\bActorSystem\b"),
        ],
    ),
    (
        "dispatchers",
        "Dispatchers（Dispatcher / ExecutionContext / Mailbox 設定・lookup）",
        [
            re.compile(r"\bpekko\.dispatch\b"),
            re.compile(r"\bdispatchers\.lookup\b"),
            re.compile(r"\bMessageDispatcher\b"),
            re.compile(r"\bExecutionContexts\b"),
            re.compile(r"\bDispatcherConfigurator\b"),
            re.compile(r"\bMailboxes\b"),
        ],
    ),
    (
        "scheduler",
        "Scheduler（scheduleOnce / scheduleWithFixedDelay / Cancellable）",
        [
            re.compile(r"\bScheduler\b"),
            re.compile(r"\bCancellable\b"),
            re.compile(r"\bscheduleOnce\b"),
            re.compile(r"\bscheduleWithFixedDelay\b"),
            re.compile(r"\bscheduleAtFixedRate\b"),
        ],
    ),
    (
        "supervision_and_actor_spawn",
        "監督とアクターの生成（systemActorOf / actorOf / Props / SupervisorStrategy / watch / Terminated）",
        [
            re.compile(r"\bsystemActorOf\b"),
            re.compile(r"\bactorOf\b"),
            re.compile(r"\bSupervisorStrategy\b"),
            re.compile(r"\bOneForOneStrategy\b"),
            re.compile(r"\bStoppingStrategy\b"),
            re.compile(r"\bProps\b"),
            re.compile(r"\bTerminated\b"),
            re.compile(r"\bActorRefFactory\b"),
            re.compile(r"\.watch\("),
        ],
    ),
    (
        "actor_ref_stages",
        "ActorRef を使う stage（Source.actorRef / Sink.actorRef / actorRefWithBackpressure / watch）",
        [
            re.compile(r"\bActorRefSourceStage\b"),
            re.compile(r"\bActorRefBackpressureSinkStage\b"),
            re.compile(r"\bActorRefWithBackpressure\b"),
            re.compile(r"\bdef\s+actorRef(?:WithBackpressure|WithAck)?\b"),
            re.compile(r"\bStatus\.(?:Success|Failure)\b"),
            re.compile(r"\bPoisonPill\b"),
            re.compile(r"\.watch\("),
        ],
    ),
    (
        "ask_and_pipe",
        "ask と pipe（pekko.pattern.ask / pipeTo / AskTimeoutException / AskStage）",
        [
            re.compile(r"\bpekko\.pattern\b"),
            re.compile(r"\bAskTimeoutException\b"),
            re.compile(r"\bpipe\("),
            re.compile(r"\bpipeTo\b"),
            re.compile(r"\bdef\s+ask\b"),
        ],
    ),
    (
        "event_stream_and_logging",
        "EventStream と Logging（LoggingAdapter / Logging / BusLogging / DeadLetter）",
        [
            re.compile(r"\bpekko\.event\b"),
            re.compile(r"\bLoggingAdapter\b"),
            re.compile(r"\bLogging\("),
            re.compile(r"\bBusLogging\b"),
            re.compile(r"\bDeadLetter\b"),
            re.compile(r"\beventStream\b"),
        ],
    ),
    ("coordinated_shutdown", "CoordinatedShutdown", [re.compile(r"\bCoordinatedShutdown\b")]),
    (
        "serialization",
        "Serialization（Serializer / SerializationExtension / StreamRefSerializer / protobuf）",
        [
            re.compile(r"\bpekko\.serialization\b"),
            re.compile(r"\bSerializerWithStringManifest\b"),
            re.compile(r"\bBaseSerializer\b"),
            re.compile(r"\bSerializationExtension\b"),
            re.compile(r"\bJavaSerializer\b"),
        ],
    ),
    (
        "io_tcp_tls",
        "IO / TCP / ByteString（pekko.io.Tcp / IO(Tcp) / ByteString）",
        [
            re.compile(r"\bpekko\.io\.Tcp\b"),
            re.compile(r"\bpekko\.io\.IO\b"),
            re.compile(r"\bpekko\.io\.Inet\b"),
            re.compile(r"\bByteString\b"),
        ],
    ),
    (
        "typed_adapter",
        "Typed の adapter（stream-typed: ActorSource / ActorSink / ActorFlow / ActorRefAdapter）",
        [re.compile(r"\bpekko\.actor\.typed\b"), re.compile(r"\btoClassic\b"), re.compile(r"\bAskPattern\b")],
    ),
]


def _record_non_stream_imports(line: str, import_counts: collections.Counter[str]) -> None:
    m_grp = re.match(r"^\s*import\s+(?:org\.apache\.)?pekko\.\{([^}]+)\}", line)
    if m_grp:
        for item in m_grp.group(1).split(","):
            name = item.split("=>", 1)[0].strip()
            if name and name != "_" and not name.startswith("stream"):
                import_counts[f"pekko.{name}"] += 1
        return
    m_imp = re.match(r"^\s*import\s+(?:org\.apache\.)?(pekko\.[A-Za-z0-9_.]+)", line)
    if m_imp:
        pkg_parts = m_imp.group(1).split(".")
        pkg = ".".join(pkg_parts[:3]) if len(pkg_parts) >= 3 else m_imp.group(1)
        if not pkg.startswith("pekko.stream"):
            import_counts[pkg] += 1


def _scan_file_deps(path: str, text: str, cat_hits: dict[str, dict], import_counts: collections.Counter[str]) -> None:
    for lineno, line in enumerate(text.splitlines(), 1):
        _record_non_stream_imports(line, import_counts)
        for key, _, patterns in DEP_CATEGORIES:
            if any(rx.search(line) for rx in patterns):
                entry = cat_hits[key]
                entry["total_hits"] += 1
                samples = entry["files"].setdefault(path, [])
                if len(samples) < 5:
                    samples.append({"line": lineno, "text": line.strip()[:120]})


def cmd_deps(args) -> int:
    pekko_repo = os.path.expanduser(args.pekko)
    commit = git_resolve_commit(pekko_repo, args.ref)
    files = sorted(
        p
        for p in git_ls_tree(pekko_repo, commit, ("stream/src/main", "stream-typed/src/main"))
        if p.endswith((".scala", ".java"))
    )

    cat_hits: dict[str, dict] = {
        key: {"title": title, "files": {}, "total_hits": 0} for key, title, _ in DEP_CATEGORIES
    }
    import_counts: collections.Counter[str] = collections.Counter()
    for path in files:
        _scan_file_deps(path, git_show_text(pekko_repo, commit, path), cat_hits, import_counts)

    summary = {
        key: {
            "title": info["title"],
            "file_count": len(info["files"]),
            "total_hits": info["total_hits"],
            "top_files": [{"file": fp, "samples": samples} for fp, samples in sorted(info["files"].items())],
        }
        for key, info in cat_hits.items()
    }
    out = {
        "pekko_ref": args.ref,
        "pekko_commit": commit,
        "scanned_files": len(files),
        "non_stream_imports_top30": import_counts.most_common(30),
        "categories": summary,
    }
    if args.json:
        pathlib.Path(args.json).write_text(json.dumps(out, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    sys.stdout.write(f"Scanned {len(files)} main files at {args.ref} ({commit[:10]})\n")
    return 0
