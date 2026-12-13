# SPDX-License-Identifier: Apache-2.0
"""Replay ask timeout diagnostic target path, duration milliseconds, and message type (#125)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture, project_stream_value

FIXTURE = actor_fixture(
    "ask_timeout_diagnostic",
    runs=(
        "targetDiagnosticDistinguishesTargetsTest",
        "timeoutDiagnosticDistinguishesDurationsTest",
        "messageTypeDiagnosticDistinguishesTypesTest",
        "repliedAskHasNoTimeoutDiagnosticTest",
    ),
    fields=("phase", "reqTarget", "reqTimeout", "reqMessageType", "diagTarget", "diagTimeout", "diagMessageType"),
    mutants=(
        Mutant(name="drop_target", edits=(), runs=("bugDropTargetDiagnosticTest",)),
        Mutant(name="wrong_target", edits=(), runs=("bugWrongTargetDiagnosticTest",)),
        Mutant(name="drop_timeout", edits=(), runs=("bugDropTimeoutDiagnosticTest",)),
        Mutant(name="wrong_timeout", edits=(), runs=("bugWrongTimeoutDiagnosticTest",)),
        Mutant(name="drop_message_type", edits=(), runs=("bugDropMessageTypeDiagnosticTest",)),
        Mutant(name="wrong_message_type", edits=(), runs=("bugWrongMessageTypeDiagnosticTest",)),
    ),
    project=project_stream_value,
)
