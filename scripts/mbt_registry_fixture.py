# SPDX-License-Identifier: Apache-2.0
"""Write test registries given in the shape of the removed single files (#1417).

A test builds a registry as one document, the way ``ledger/mbt-targets.json``,
``mbt-replays.json`` and ``quint-verify.json`` held it, and writes it as one
file per entry. Writing replaces the whole registry, as rewriting the single
file did.
"""

from __future__ import annotations

import shutil
from pathlib import PurePosixPath

import mbt_registry

READERS = {
    mbt_registry.TARGETS_FILE: mbt_registry.load_targets,
    mbt_registry.REPLAYS_FILE: mbt_registry.load_replays,
    mbt_registry.QUINT_FILE: mbt_registry.load_quint,
}


def entries(single_file, document):
    """Map each entry file of ``document`` to its value."""
    if single_file == mbt_registry.TARGETS_FILE:
        files = {f"{mbt_registry.TARGETS_DIR}/{key}.json": row for key, row in document["targets"].items()}
        files.update(
            {f"{mbt_registry.RETIRED_DIR}/{key}.json": reason for key, reason in document.get("retired", {}).items()}
        )
        return files
    if single_file == mbt_registry.REPLAYS_FILE:
        return {
            f"{mbt_registry.REPLAYS_DIR}/{key}.json": {"spec": spec, **row}
            for spec, rows in document.items()
            for key, row in rows.items()
        }
    return {f"{mbt_registry.QUINT_DIR}/{PurePosixPath(entry['spec']).stem}.json": entry for entry in document["specs"]}


def write_registry(root, single_file, document):
    directory = next(registry[1] for registry in mbt_registry.REGISTRIES if registry[0] == single_file)
    shutil.rmtree(root / directory, ignore_errors=True)
    (root / directory).mkdir(parents=True)
    for path, value in entries(single_file, document).items():
        mbt_registry.write_json(root / path, value)


def read_registry(root, single_file):
    return READERS[single_file](mbt_registry.WorkTree(root))
