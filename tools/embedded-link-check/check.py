# SPDX-License-Identifier: Apache-2.0
"""Links the embedded binary of this directory and checks where the
registrations of `library_extension!` land (#1013, #852).

fraktor-actor-kernel's build.rs writes the linker script `fraktor-ext.x` to
its OUT_DIR and puts that directory on the link search path (#950: the
bundle's build script no longer does). A board adds
`-Tfraktor-ext.x` next to cortex-m-rt's `-Tlink.x`, and the script places
the registrations in FLASH after `.rodata`. This script links the binary
in both profiles, with the script and, as the control, without it, and
checks for each link:

- that OUT_DIR holds `fraktor-ext.x`;
- where the section of the registrations is: in FLASH after `.rodata`,
  in the image, holding the internal registrations required by the kernel
  and the one registration of src/main.rs. Without the script it must be outside FLASH,
  which shows that the check of the placement can fail.

Every link runs before the script exits, and the results go to stdout and,
on GitHub Actions, to the job summary.

Usage: python3 tools/embedded-link-check/check.py
"""

from __future__ import annotations

import argparse
import json
import os
import re
import struct
import subprocess
import sys
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

HERE = Path(__file__).resolve().parent
SLICE_SOURCE = (
    HERE.parents[1]
    / "crates"
    / "fraktor-actor-kernel"
    / "src"
    / "kernel"
    / "actor"
    / "extension"
    / "library_extension.rs"
)
TARGET = "thumbv7em-none-eabihf"
BINARY = "embedded-link-check"
SCRIPT = "fraktor-ext.x"
PROFILES = ("debug", "release")

# A registration is a u32 mark and a function pointer on a 32-bit target.
ENTRY_SIZE = 8

# Where the section came to.
IN_FLASH = "in FLASH after .rodata"
OUTSIDE_FLASH = "outside FLASH"
LINK_FAILED = "link failed"
NO_SECTION = "no section"
NOT_IN_IMAGE = "not in the image"
BEFORE_RODATA = "before the end of .rodata"
WRONG_CONTENTS = "wrong contents"

SHT_PROGBITS = 1
# The package id of fraktor-actor-kernel, whose build script writes the
# linker script, in both of cargo's spellings. The bundle fraktor-actor runs a
# build script too, for `links`, and its OUT_DIR holds no linker script.
FRAKTOR_ACTOR_ID = re.compile(r"/crates/fraktor-actor-kernel(#|\)| )")


@dataclass(frozen=True)
class Scenario:
    name: str
    scripts: tuple[str, ...]
    expect: str
    features: tuple[str, ...] = ()


SCENARIOS = (
    Scenario("with -Tfraktor-ext.x", ("link.x", SCRIPT), IN_FLASH),
    Scenario("with -Tfraktor-ext.x (embassy)", ("link.x", SCRIPT), IN_FLASH, ("embassy",)),
    Scenario("control: without -Tfraktor-ext.x", ("link.x",), OUTSIDE_FLASH),
)


@dataclass(frozen=True)
class Section:
    name: str
    kind: int
    address: int
    size: int
    contents: bytes

    @property
    def end(self) -> int:
        return self.address + self.size


@dataclass(frozen=True)
class Region:
    origin: int
    length: int

    def holds(self, section: Section) -> bool:
        return self.origin <= section.address and section.end <= self.origin + self.length


@dataclass(frozen=True)
class RegistrationMarks:
    names: dict[int, str]
    counts: Counter[str]


def slice_name(source: str) -> str:
    """The name of the slice, read as build.rs reads it."""
    for line in source.splitlines():
        declared = re.fullmatch(r"pub static (\w+): \[LibraryExtension\];", line.strip())
        if declared:
            return declared.group(1)
    raise SystemExit(f"{SLICE_SOURCE} declares no slice of link-time registrations")


def marks(source: str) -> RegistrationMarks:
    """The kernel's required marks and the test binary's one library registration."""
    internal = re.search(r"const EXPECTED_FROM_FRAKTOR: usize = ([1-9][0-9]*);", source)
    if internal is None:
        raise SystemExit(f"{SLICE_SOURCE} defines no positive EXPECTED_FROM_FRAKTOR")
    expected = Counter({"FRAKTOR_MARK": int(internal.group(1)), "LIBRARY_MARK": 1})
    found = {}
    for name in expected:
        value = re.search(rf"const {name}: u32 = (0x[0-9A-Fa-f_]+);", source)
        if value is None:
            raise SystemExit(f"{SLICE_SOURCE} defines no {name}")
        found[int(value.group(1).replace("_", ""), 16)] = name
    return RegistrationMarks(found, expected)


def flash(memory_x: str) -> Region:
    """The FLASH region of a memory.x."""
    region = re.search(r"FLASH\s*:\s*ORIGIN\s*=\s*(0x[0-9A-Fa-f]+)\s*,\s*LENGTH\s*=\s*(\d+)([KM]?)", memory_x)
    if region is None:
        raise SystemExit("memory.x names no FLASH region")
    scale = {"": 1, "K": 1024, "M": 1024 * 1024}[region.group(3)]
    return Region(int(region.group(1), 16), int(region.group(2)) * scale)


def read_sections(elf: bytes) -> dict[str, Section]:
    """The sections of a 32-bit little-endian ELF file, by name."""
    if elf[:4] != b"\x7fELF" or elf[4] != 1 or elf[5] != 1:
        raise ValueError("not a 32-bit little-endian ELF file")
    (shoff,) = struct.unpack_from("<I", elf, 0x20)
    shentsize, shnum, shstrndx = struct.unpack_from("<HHH", elf, 0x2E)
    headers = [struct.unpack_from("<10I", elf, shoff + index * shentsize) for index in range(shnum)]
    names_at = headers[shstrndx][4]
    sections = {}
    for name_offset, kind, _flags, address, offset, size, *_ in headers[1:]:
        start = names_at + name_offset
        name = elf[start : elf.index(b"\0", start)].decode()
        contents = elf[offset : offset + size] if kind == SHT_PROGBITS else b""
        sections[name] = Section(name, kind, address, size, contents)
    return sections


def placement(sections: dict[str, Section], slice: str, region: Region, known: RegistrationMarks) -> tuple[str, str]:
    """Where the section of the registrations came to, and a detail."""
    section = sections.get(f"linkme_{slice}")
    if section is None:
        return NO_SECTION, f"no section linkme_{slice}"
    where = f"{section.address:#010x}, {section.size} bytes"
    if not region.holds(section):
        return OUTSIDE_FLASH, where
    if section.kind != SHT_PROGBITS:
        return NOT_IN_IMAGE, f"{where}, type {section.kind}"
    rodata = sections.get(".rodata")
    if rodata is not None and section.address < rodata.end:
        return BEFORE_RODATA, f"{where}, .rodata ends at {rodata.end:#010x}"
    words = struct.unpack_from(f"<{len(section.contents) // 4}I", section.contents)
    found = Counter(known.names[word] for word in words if word in known.names)
    expected_size = sum(known.counts.values()) * ENTRY_SIZE
    if found != known.counts or section.size != expected_size:
        return WRONG_CONTENTS, f"{where}, marks {dict(found)}"
    return IN_FLASH, f"{where}, marks {dict(found)}"


@dataclass(frozen=True)
class Build:
    returncode: int
    out_dir: Path | None
    executable: Path | None
    errors: tuple[str, ...]


def read_cargo(returncode: int, stdout: str) -> Build:
    """fraktor-actor-kernel's OUT_DIR, the binary and the errors, from cargo's JSON."""
    out_dir = executable = None
    errors = []
    for line in stdout.splitlines():
        if not line.startswith("{"):
            continue
        message = json.loads(line)
        reason = message.get("reason")
        if reason == "build-script-executed" and FRAKTOR_ACTOR_ID.search(message["package_id"]):
            out_dir = Path(message["out_dir"])
        elif reason == "compiler-artifact" and message["target"]["name"] == BINARY and message.get("executable"):
            executable = Path(message["executable"])
        elif reason == "compiler-message" and message["message"]["level"] == "error":
            errors.append(message["message"]["rendered"])
    return Build(returncode, out_dir, executable, tuple(errors))


def link(scenario: Scenario, profile: str, target: str = TARGET) -> Build:
    command = ["cargo", "rustc", "--locked", "--bin", BINARY, "--target", target, "--message-format=json"]
    if scenario.features:
        command += ["--features", ",".join(scenario.features)]
    if profile == "release":
        command.append("--release")
    command += ["--", "-L", f"native={HERE}"]
    for script in scenario.scripts:
        command += ["-C", f"link-arg=-T{script}"]
    built = subprocess.run(command, cwd=HERE, capture_output=True, text=True, check=False)
    build = read_cargo(built.returncode, built.stdout)
    if built.returncode != 0:
        print(f"--- {scenario.name} ({profile}, {target}): {' '.join(command)}", file=sys.stderr)
        print("".join(build.errors) or built.stderr, file=sys.stderr)
    return build


def clean(profile: str, target: str = TARGET) -> None:
    """Drops fraktor-actor-kernel's build of the profile, so that its build script
    runs again into an empty OUT_DIR: a script left by an earlier run must
    not pass for one this run wrote."""
    command = ["cargo", "clean", "-p", "fraktor-actor-kernel", "--target", target]
    if profile == "release":
        command.append("--release")
    subprocess.run(command, cwd=HERE, check=True)


def check(
    scenario: Scenario, profile: str, slice: str, region: Region, known: RegistrationMarks, target: str = TARGET
) -> tuple[bool, str, str]:
    """Whether OUT_DIR holds the script, where the section came to, and a detail."""
    build = link(scenario, profile, target)
    written = build.out_dir is not None and (build.out_dir / SCRIPT).is_file()
    if build.returncode != 0 or build.executable is None:
        lines = [line.strip() for error in build.errors for line in error.splitlines()]
        linker = [line for line in lines if "lld: error" in line]
        return written, LINK_FAILED, (linker or [line for line in lines if "error" in line] or [""])[0]
    outcome, detail = placement(read_sections(build.executable.read_bytes()), slice, region, known)
    return written, outcome, detail


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify embedded cortex-m-rt linking with -Tfraktor-ext.x.")
    parser.add_argument("--target", default=TARGET, help=f"Rust target triple (default: {TARGET})")
    args = parser.parse_args(argv)
    target = args.target
    source = SLICE_SOURCE.read_text()
    slice = slice_name(source)
    known = marks(source)
    region = flash((HERE / "memory.x").read_text())
    rows = [
        f"### Embedded link check, {target}",
        "",
        f"Section: `linkme_{slice}`, FLASH {region.origin:#010x} + {region.length:#x}",
        "",
    ]
    rows += [
        f"| link | profile | {SCRIPT} in OUT_DIR | expected | observed | verdict | detail |",
        "|:--|:--|:--|:--|:--|:--|:--|",
    ]
    failed = 0
    for profile in PROFILES:
        clean(profile, target)
        for scenario in SCENARIOS:
            written, observed, detail = check(scenario, profile, slice, region, known, target)
            ok = written and observed == scenario.expect
            failed += not ok
            verdict = "ok" if ok else "**unexpected**"
            rows.append(
                f"| {scenario.name} | {profile} | {'yes' if written else '**no**'} | {scenario.expect} | {observed} | {verdict} | {detail.replace('|', '/')} |"
            )
    report = "\n".join(rows) + "\n"
    print(report)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as out:
            out.write(report)
    if failed:
        print(f"{failed} links differ from the expected", file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
