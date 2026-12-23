#!/usr/bin/env python3
"""Generate THIRD-PARTY-NOTICES.txt for the shipped binaries and images.

mqttd is Apache-2.0 (the LICENSE file). The release binaries — mqttd, mqttd-fips,
mqtt-bridge and mqttd-operator — and the three container images built from them also
contain other people's code, and most of those licences ask that whoever redistributes
a binary passes the licence text and the copyright notices along with it (MIT, BSD,
ISC, Unicode, the OpenSSL and SSLeay licences, and Apache-2.0 section 4). This script
writes the file that does that, and the release pipeline ships it beside every binary
and inside every image.

What is in a binary comes from the lockfile, not from a list a person keeps:

  * `cargo tree -e normal` for each shipped binary (the fips one with
    `--features mqttd/fips`) on each release target gives the crates that are
    compiled in. Build and dev dependencies are left out: they run at build time and
    none of their code reaches the binary.
  * Each crate's own licence files are read from the crate as cargo fetched it. A
    crate that ships none is covered by the canonical text of a licence its
    `license` expression offers, and only when that licence's text carries no
    copyright line of its own (Apache-2.0, alone or WITH LLVM-exception); any other
    crate with no file stops the run.
  * Licence files deeper in a crate belong to code the crate bundles (AWS-LC, PCRE2,
    zlib, liblz4, mimalloc, ...). licenses/notices.toml says, per crate, which of
    them describe code that is compiled in and which do not; a nested licence file
    it does not classify stops the run, so a dependency update that starts bundling
    new code cannot pass unseen.
  * What cargo knows nothing about — the jq WebAssembly module every mqttd embeds,
    built from C sources by crates/mqtt-wasm-sandbox/jq-module/build.sh; code
    translated from Erlang/OTP; the Rust standard library, musl libc and libunwind
    that the static musl toolchain links into every binary — is listed in
    licenses/notices.toml with its licence texts under licenses/texts/. Each entry
    names the pin in the tree that it was checked against, and the run stops when
    that pin moves.
  * A crate's licence files must hold a licence's own words; a file that only
    points at texts kept elsewhere stops the run until notices.toml includes them.

The output is deterministic for a given lockfile and tree. It is generated at
release time, not committed: the lockfile moves every week (Dependabot), and a
committed copy would be stale between releases. CI runs the same script on every
change, so a dependency whose licence cannot be resolved fails there, not at a
release.

The same manifest feeds the SBOM: `--sbom` adds the components cargo cannot see
(those with an `sbom` table) to a CycloneDX SBOM that cargo-cyclonedx wrote, as
dependencies of the crate that embeds them, so a scanner reading the SBOM sees
Oniguruma and jq in mqttd.

Usage:
    python3 scripts/release/gen-third-party-notices.py --out dist/THIRD-PARTY-NOTICES.txt
    python3 scripts/release/gen-third-party-notices.py --out - --no-fetch
    python3 scripts/release/gen-third-party-notices.py --sbom sbom.cdx.json --binary mqttd
    python3 scripts/release/gen-third-party-notices.py --self-test
"""

from __future__ import annotations

import argparse
import fnmatch
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import textwrap
import tomllib
from dataclasses import dataclass, field
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
MANIFEST = REPO / "licenses" / "notices.toml"

# The shipped binaries, each built on its own by scripts/release/build-repro.sh (so
# features are resolved per binary, as here), and the targets the release builds.
ARTIFACTS = (
    ("mqttd", "mqttd", ()),
    ("mqttd-fips", "mqttd", ("mqttd/fips",)),
    ("mqtt-bridge", "mqtt-bridge", ()),
    ("mqttd-operator", "mqttd-operator", ()),
)
TARGETS = ("x86_64-unknown-linux-musl", "aarch64-unknown-linux-musl")

# A licence file, by name: LICENSE, LICENCE, COPYING, COPYRIGHT, NOTICE, UNLICENSE,
# PATENTS, with any suffix (LICENSE-MIT, LICENSE.md, LICENCE.md, NOTICE.txt). Source
# files that happen to start with one of those words (copying.rs) are not.
LICENCE_NAME = re.compile(r"^(licen[cs]e|copying|copyright|notice|unlicense|patents)", re.I)
# A folder of licence texts (LICENSES/, .licenses/): every file in it is one, whatever
# its name (granit-parser keeps `ChenYuheng-MIT` and the like there).
LICENCE_DIR = re.compile(r"^\.?licen[cs]es?$", re.I)
# Words each licence's own text contains, so a licence file that only points elsewhere
# ("see .licenses/ChenYuheng-MIT") is not taken for the licence.
LICENCE_BODY = re.compile("|".join((
    r"Permission is hereby granted",                                     # MIT, BSL-1.0, Unicode
    r"TERMS AND CONDITIONS FOR USE, REPRODUCTION,\s+AND DISTRIBUTION",   # Apache-2.0
    r"Redistribution and use in source and binary forms",                # BSD
    r"Permission to use, copy, modify,? and(/or)? distribute",           # ISC, 0BSD
    r"This is free and unencumbered software",                           # Unlicense
    r"Mozilla Public License,? [Vv]ersion 2\.0",                         # MPL-2.0
    r"Community Data License Agreement",                                 # CDLA
    r"CC0 1\.0 Universal|Creative Commons",                              # CC0
    r"This software is provided 'as-is'",                                # Zlib
)))
SOURCE_SUFFIXES = {
    ".rs", ".c", ".h", ".cc", ".cpp", ".hpp", ".s", ".asm", ".py", ".go", ".js",
    ".ts", ".java", ".pl", ".pm", ".sh", ".toml", ".json", ".yml", ".yaml", ".html",
    ".in", ".cmake", ".bzl", ".proto", ".zig",
}

# Canonical texts for a crate that ships no licence file. Only licences whose text
# names no copyright holder: the text alone is then exactly the licence. The
# project's own LICENSE is the canonical Apache-2.0 text, byte for byte.
FALLBACK = {
    "Apache-2.0": ("LICENSE",),
    "Apache-2.0 WITH LLVM-exception": ("licenses/texts/spdx/Apache-2.0-WITH-LLVM-exception.txt",),
}


class Stop(Exception):
    """A fact this script cannot resolve on its own: fix the tree or the manifest."""


@dataclass
class Crate:
    name: str
    version: str
    license: str
    directory: Path
    authors: list[str]
    repository: str
    used_by: set[str] = field(default_factory=set)
    texts: list[tuple[str, str]] = field(default_factory=list)  # (label, text)
    note: str = ""


@dataclass
class Component:
    name: str
    version: str
    license: str
    used_by: list[str]
    via: str
    source: str
    texts: list[tuple[str, str]]


def run(cmd: list[str]) -> str:
    # The workflows set CARGO_TERM_COLOR=always, and cargo tree then colours its
    # `(*)` marks even into a pipe; this script reads that output as text.
    env = {**os.environ, "CARGO_TERM_COLOR": "never"}
    try:
        return subprocess.run(
            cmd, cwd=REPO, check=True, capture_output=True, text=True, env=env
        ).stdout
    except subprocess.CalledProcessError as e:
        raise Stop(f"{' '.join(cmd)} failed:\n{e.stderr.strip()}") from e


def is_licence_file(name: str) -> bool:
    if not LICENCE_NAME.match(name):
        return False
    return Path(name).suffix.lower() not in SOURCE_SUFFIXES


def read_text(path: Path) -> str:
    data = path.read_bytes()
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        text = data.decode("latin-1")
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    lines = [line.rstrip() for line in text.split("\n")]
    while lines and not lines[0]:
        lines.pop(0)
    while lines and not lines[-1]:
        lines.pop()
    return "\n".join(lines) + "\n"


def offered_licences(expr: str) -> list[str]:
    """The licences a crate's `license` field lets a recipient choose from, when it
    is a plain disjunction (`A OR B`, or the old `A/B`); otherwise the whole
    expression, which the fallback then has to match exactly."""
    e = expr.strip()
    if "(" in e or " AND " in e:
        return [e]
    parts = re.split(r"\s+OR\s+|\s*/\s*", e)
    return [p.strip() for p in parts if p.strip()]


def crate_texts(crate: Crate, rules: dict) -> None:
    """Fill `crate.texts` from the crate's own files, the manifest, or the fallback."""
    d = crate.directory
    rule = rules.get(crate.name, {})
    include = rule.get("include", [])
    ignore = rule.get("ignore", [])
    for key in rule:
        if key not in ("include", "ignore", "extra", "expect", "acknowledgments", "why"):
            raise Stop(f"licenses/notices.toml [crates.{crate.name}]: unknown key {key!r}")

    found: list[str] = []
    unclassified: list[str] = []
    for root, dirs, files in os.walk(d):
        dirs[:] = sorted(x for x in dirs if x not in (".git", "target"))
        rel_root = os.path.relpath(root, d)
        in_licence_dir = rel_root != "." and any(
            LICENCE_DIR.match(part) for part in Path(rel_root).parts
        )
        for f in sorted(files):
            rel = f if rel_root == "." else f"{rel_root}/{f}".replace(os.sep, "/")
            if not (is_licence_file(f) or in_licence_dir
                    or any(fnmatch.fnmatchcase(rel, g) for g in include)):
                continue
            if rel_root == ".":
                found.append(rel)
            elif any(fnmatch.fnmatchcase(rel, g) for g in include):
                found.append(rel)
            elif not any(fnmatch.fnmatchcase(rel, g) for g in ignore):
                unclassified.append(rel)
    for g in include:
        if not any(fnmatch.fnmatchcase(r, g) for r in found):
            raise Stop(
                f"{crate.name} {crate.version}: licenses/notices.toml includes {g!r}, "
                f"which the crate no longer has. Re-check what the crate bundles."
            )
    if unclassified:
        raise Stop(
            f"{crate.name} {crate.version} bundles licence files that "
            f"licenses/notices.toml does not classify: {', '.join(unclassified)}.\n"
            f"Read them and the crate's build script, then add each to "
            f"[crates.{crate.name}] include (its code is compiled into a shipped "
            f"binary) or ignore (it is not)."
        )
    for rel in sorted(set(found), key=lambda r: (r.count("/"), r.lower())):
        crate.texts.append((rel, read_text(d / rel)))

    for path, needle in rule.get("expect", []):
        p = d / path
        if not p.is_file() or needle not in p.read_text(errors="replace"):
            raise Stop(
                f"{crate.name} {crate.version}: licenses/notices.toml expects {path} to "
                f"contain {needle!r}; it does not. The extra licence text for this crate "
                f"was checked against that; re-check it against what the crate bundles now."
            )
    for extra in rule.get("extra", []):
        p = REPO / extra
        if not p.is_file():
            raise Stop(f"licenses/notices.toml [crates.{crate.name}] extra: {extra} is missing")
        crate.texts.append((extra, read_text(p)))

    if crate.texts:
        if not any(LICENCE_BODY.search(text) for _, text in crate.texts):
            raise Stop(
                f"{crate.name} {crate.version} ({crate.license}): its licence files "
                f"({', '.join(label for label, _ in crate.texts)}) hold no licence text, "
                f"only words about one. Find the texts they point to and add them to "
                f"[crates.{crate.name}] include in licenses/notices.toml (or commit them "
                f"under licenses/texts/ and name them in extra)."
            )
        return
    for choice in offered_licences(crate.license):
        if choice in FALLBACK:
            crate.note = (
                f"The crate ships no licence file. It is offered under {crate.license}; "
                f"this distribution takes it under {choice}, whose text follows."
            )
            for path in FALLBACK[choice]:
                crate.texts.append((f"canonical {choice} text", read_text(REPO / path)))
            return
    raise Stop(
        f"{crate.name} {crate.version} ({crate.license}) ships no licence file, and none "
        f"of its licences has a copyright-free canonical text this script may stand in "
        f"with. Find the crate's upstream licence file, commit it under licenses/texts/ "
        f"and name it in licenses/notices.toml [crates.{crate.name}] extra."
    )


def tree(target: str, package: str, features: tuple[str, ...]) -> set[tuple[str, str, bool]]:
    cmd = [
        "cargo", "tree", "--locked", "--color", "never", "-e", "normal", "--target",
        target, "-p", package, "--prefix", "none", "-f", "{p}",
    ]
    for f in features:
        cmd += ["--features", f]
    out = set()
    for line in run(cmd).splitlines():
        line = line.replace(" (*)", "").replace(" (proc-macro)", "").strip()
        if not line:
            continue
        m = re.match(r"^(\S+) v(\S+)(?: \((.+)\))?$", line)
        if not m:
            raise Stop(f"cargo tree printed a line this script does not read: {line!r}")
        name, version, source = m.groups()
        local = bool(source) and source.startswith("/")
        out.add((name, version, local))
    return out


def collect_crates(fetch: bool, manifest: dict) -> tuple[dict[tuple[str, str], Crate], list[str]]:
    if fetch:
        run(["cargo", "fetch", "--locked"])
    meta = json.loads(
        run(["cargo", "metadata", "--locked", "--all-features", "--format-version", "1"])
    )
    packages = {(p["name"], p["version"]): p for p in meta["packages"]}
    rules = manifest.get("crates", {})
    crates: dict[tuple[str, str], Crate] = {}
    ours: set[str] = set()
    for artifact, package, features in ARTIFACTS:
        for target in TARGETS:
            for name, version, local in tree(target, package, features):
                p = packages.get((name, version))
                if p is None:
                    raise Stop(f"cargo metadata does not know {name} {version}")
                if p["source"] is None:
                    if p.get("license") != "Apache-2.0":
                        raise Stop(
                            f"workspace crate {name} is licensed {p.get('license')!r}; this "
                            f"file states every workspace crate is Apache-2.0 (LICENSE)"
                        )
                    ours.add(name)
                    continue
                key = (name, version)
                if key not in crates:
                    if not p.get("license"):
                        raise Stop(f"{name} {version} declares no `license` expression")
                    crates[key] = Crate(
                        name=name,
                        version=version,
                        license=p["license"],
                        directory=Path(p["manifest_path"]).parent,
                        authors=list(p.get("authors") or []),
                        repository=p.get("repository") or "",
                    )
                crates[key].used_by.add(artifact)
    for name in rules:
        if not any(c.name == name for c in crates.values()):
            raise Stop(
                f"licenses/notices.toml has [crates.{name}], which no shipped binary "
                f"contains any more. Remove the entry."
            )
    for c in crates.values():
        crate_texts(c, rules)
    return crates, sorted(ours)


def check_pin(entry: dict, where: str) -> None:
    pin = entry.get("pin")
    if not pin:
        raise Stop(f"{where}: every component names the pin it was checked against (pin)")
    path, needle = pin
    p = REPO / path
    if not p.is_file() or needle not in p.read_text():
        raise Stop(
            f"{where}: its licence texts were checked against {path} containing "
            f"{needle!r}, and it no longer does. Fetch the licence files of the new "
            f"version, replace them under licenses/texts/ and update the entry."
        )


def collect_components(manifest: dict) -> list[Component]:
    out = []
    known = {a for a, _, _ in ARTIFACTS}
    for i, e in enumerate(manifest.get("components", [])):
        where = f"licenses/notices.toml components[{i}] ({e.get('name', '?')})"
        for k in ("name", "version", "license", "used_by", "via", "source", "files", "pin"):
            if k not in e:
                raise Stop(f"{where}: missing {k}")
        unknown = set(e["used_by"]) - known
        if unknown:
            raise Stop(f"{where}: used_by names no shipped binary: {sorted(unknown)}")
        check_pin(e, where)
        texts = []
        for f in e["files"]:
            p = REPO / f
            if not p.is_file():
                raise Stop(f"{where}: {f} is missing")
            texts.append((f, read_text(p)))
        out.append(Component(e["name"], e["version"], e["license"], list(e["used_by"]),
                             e["via"], e["source"], texts))
    return out


def key_of(text: str) -> str:
    """Texts that differ only in whitespace are the same text."""
    return hashlib.sha256(" ".join(text.split()).encode()).hexdigest()


def wrap(s: str, indent: str = "") -> str:
    return textwrap.fill(s, width=80, initial_indent=indent, subsequent_indent=indent,
                         break_on_hyphens=False, break_long_words=False)


def render(crates: dict[tuple[str, str], Crate], ours: list[str],
           components: list[Component], manifest: dict) -> str:
    order = [a for a, _, _ in ARTIFACTS]

    def bins(used: set[str] | list[str]) -> str:
        return ", ".join(a for a in order if a in used)

    out: list[str] = []
    w = out.append
    w("THIRD-PARTY NOTICES")
    w("===================")
    w("")
    w(wrap(
        "mqttd is licensed under the Apache License, Version 2.0: see the LICENSE file "
        "that ships beside this one. The release binaries mqttd, mqttd-fips, mqtt-bridge "
        "and mqttd-operator, and the container images built from them, also contain the "
        "third-party software listed below, each under its own licence, whose terms and "
        "notices follow."))
    w("")
    w(wrap(
        "This file is generated from Cargo.lock, the crates' own licence files and "
        "licenses/notices.toml (for what cargo does not list) by "
        "scripts/release/gen-third-party-notices.py, for the "
        + " and ".join(TARGETS) + " builds. Our own crates ("
        + ", ".join(ours) + ") are under the project's Apache-2.0 licence."))
    w("")
    w(wrap(
        "The container images are based on gcr.io/distroless/static-debian12, whose "
        "Debian packages carry their own copyright files in the image under "
        "/usr/share/doc."))
    w("")

    acks = []
    for c in sorted(crates.values(), key=lambda c: (c.name, c.version)):
        rule = manifest.get("crates", {}).get(c.name, {})
        if rule.get("acknowledgments"):
            acks.append((c, rule["acknowledgments"]))
    if acks:
        w("Acknowledgments")
        w("---------------")
        w("")
        for c, lines in acks:
            verb = "includes" if len(c.used_by) == 1 else "include"
            w(wrap(f"{bins(c.used_by)} {verb} {c.name} {c.version}, whose licence asks "
                   f"that the following acknowledgments be retained and displayed:"))
            w("")
            for line in lines:
                w(wrap(line, "    "))
                w("")

    w("Contents")
    w("--------")
    w("")
    w(f"1. Components cargo does not list ({len(components)})")
    w("")
    for comp in components:
        w(wrap(f"{comp.name} {comp.version}", "   "))
        w(wrap(f"Licence: {comp.license}", "      "))
        w(wrap(f"In: {bins(comp.used_by)} ({comp.via})", "      "))
        w(wrap(f"Source: {comp.source}", "      "))
        w("")
    w(f"2. Rust crates ({len(crates)})")
    w("")
    name_w = max(len(f"{c.name} {c.version}") for c in crates.values())
    for c in sorted(crates.values(), key=lambda c: (c.name, c.version)):
        label = f"{c.name} {c.version}"
        w(f"   {label:<{name_w}}  {c.license}")
        w(f"   {'':<{name_w}}  in: {bins(c.used_by)}")
    w("")

    # One copy of each distinct text, with every user of it named above it.
    groups: dict[str, dict] = {}
    for comp in components:
        for label, text in comp.texts:
            g = groups.setdefault(key_of(text), {"text": text, "users": []})
            g["users"].append(f"{comp.name} {comp.version.split(',')[0]} ({label})")
    for c in sorted(crates.values(), key=lambda c: (c.name, c.version)):
        for label, text in c.texts:
            g = groups.setdefault(key_of(text), {"text": text, "users": []})
            note = f" — {c.note}" if c.note else ""
            g["users"].append(f"{c.name} {c.version} ({label}){note}")
    w("Licence texts")
    w("-------------")
    w("")
    for n, g in enumerate(groups.values(), 1):
        w("=" * 80)
        w(f"[{n}] Applies to:")
        for u in g["users"]:
            w(wrap(u, "    "))
        w("-" * 80)
        w(g["text"].rstrip("\n"))
        w("")
    return "\n".join(out).rstrip("\n") + "\n"


SBOM_KEYS = {"name", "version", "license", "purl", "cpe", "embedded_by"}


def add_to_sbom(path: Path, binary: str, manifest: dict) -> int:
    """Add the manifest's non-crate components that `binary` contains to a
    CycloneDX SBOM, each as a dependency of the crate that embeds it. Returns how
    many were added; a component already present (same bom-ref) is not added twice."""
    doc = json.loads(path.read_text())
    if doc.get("bomFormat") != "CycloneDX":
        raise Stop(f"{path} is not a CycloneDX document")
    comps = doc.setdefault("components", [])
    deps = doc.setdefault("dependencies", [])
    refs = {c.get("bom-ref") for c in comps}
    added = 0
    for i, e in enumerate(manifest.get("components", [])):
        sb = e.get("sbom")
        if not sb or binary not in e.get("used_by", []):
            continue
        where = f"licenses/notices.toml components[{i}].sbom"
        if set(sb) - SBOM_KEYS or not {"name", "version", "license", "purl", "embedded_by"} <= set(sb):
            raise Stop(f"{where}: needs name, version, license, purl, embedded_by (cpe optional)")
        check_pin(e, f"licenses/notices.toml components[{i}]")
        ref = sb["purl"]
        parent = [d for d in deps
                  if re.search(rf"/crates/{re.escape(sb['embedded_by'])}#", d.get("ref", ""))]
        if len(parent) != 1:
            raise Stop(f"{path}: expected one dependency entry for crate {sb['embedded_by']}, "
                       f"found {len(parent)}")
        if ref in refs:
            continue
        comp = {
            "type": "library",
            "bom-ref": ref,
            "name": sb["name"],
            "version": sb["version"],
            "scope": "required",
            "licenses": [{"expression": sb["license"]}],
            "purl": sb["purl"],
        }
        if "cpe" in sb:
            comp["cpe"] = sb["cpe"]
        comp["externalReferences"] = [{"type": "vcs", "url": e["source"].split(" ")[0]}]
        comps.append(comp)
        parent[0].setdefault("dependsOn", []).append(ref)
        deps.append({"ref": ref, "dependsOn": []})
        refs.add(ref)
        added += 1
    path.write_text(json.dumps(doc, indent=2) + "\n")
    return added


def load_manifest() -> dict:
    with MANIFEST.open("rb") as f:
        return tomllib.load(f)


def generate(fetch: bool) -> str:
    manifest = load_manifest()
    components = collect_components(manifest)
    crates, ours = collect_crates(fetch, manifest)
    return render(crates, ours, components, manifest)


def self_test() -> None:
    """The rules refuse what they say they refuse, without cargo."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)

        def crate(name: str, lic: str, files: dict[str, str]) -> Crate:
            d = root / name
            for rel, body in files.items():
                (d / rel).parent.mkdir(parents=True, exist_ok=True)
                (d / rel).write_text(body)
            d.mkdir(exist_ok=True)
            return Crate(name, "1.0.0", lic, d, [], "")

        def stops(c: Crate, rules: dict, needle: str) -> None:
            try:
                crate_texts(c, rules)
            except Stop as e:
                assert needle in str(e), (needle, str(e))
                return
            raise AssertionError(f"{c.name}: expected a Stop containing {needle!r}")

        m = "Copyright (c) A\nPermission is hereby granted, free of charge.\n"
        z = "This software is provided 'as-is', without any warranty.\n"
        # Root licence files are taken; a source file named copying.rs is not one.
        c = crate("plain", "MIT", {"LICENSE-MIT": m.replace("\n", "\r\n") + "\r\n",
                                   "src/copying.rs": "x"})
        crate_texts(c, {})
        assert c.texts == [("LICENSE-MIT", m)], c.texts
        # A nested licence file must be classified.
        stops(crate("bundles", "MIT", {"LICENSE": m, "vendor/zlib/LICENSE": z}), {},
              "does not classify: vendor/zlib/LICENSE")
        c = crate("bundles2", "MIT", {"LICENSE": m, "vendor/zlib/LICENSE": z,
                                       "vendor/other/COPYING": "o"})
        crate_texts(c, {"bundles2": {"include": ["vendor/zlib/LICENSE"],
                                     "ignore": ["vendor/other/*"]}})
        assert [l for l, _ in c.texts] == ["LICENSE", "vendor/zlib/LICENSE"], c.texts
        # An include that no longer matches stops the run.
        stops(crate("moved", "MIT", {"LICENSE": m}), {"moved": {"include": ["c/LICENSE"]}},
              "no longer has")
        # A licence file that only points at the texts stops the run; the texts in a
        # licence folder, whatever their names, must then be classified and included.
        pointer = {"LICENSE": "Licensed under [MIT](.licenses/A-MIT).\n", ".licenses/A-MIT": m}
        stops(crate("pointer", "MIT", pointer), {}, "does not classify: .licenses/A-MIT")
        stops(crate("pointer2", "MIT", pointer),
              {"pointer2": {"ignore": [".licenses/*"]}}, "hold no licence text")
        c = crate("pointer3", "MIT", pointer)
        crate_texts(c, {"pointer3": {"include": [".licenses/*"]}})
        assert [l for l, _ in c.texts] == ["LICENSE", ".licenses/A-MIT"], c.texts
        # An include names any file, whatever its name.
        c = crate("odd", "MIT", {"LICENSE": "see vendor/terms\n", "vendor/terms": m})
        crate_texts(c, {"odd": {"include": ["vendor/terms"]}})
        assert [l for l, _ in c.texts] == ["LICENSE", "vendor/terms"], c.texts
        # No file: the Apache-2.0 fallback, chosen from a disjunction; MIT alone stops.
        c = crate("bare", "MIT OR Apache-2.0", {})
        crate_texts(c, {})
        assert c.texts and c.texts[0][0] == "canonical Apache-2.0 text", c.texts
        assert c.texts[0][1] == read_text(REPO / "LICENSE")
        assert "under Apache-2.0" in c.note
        c = crate("bare-llvm", "Apache-2.0 WITH LLVM-exception", {})
        crate_texts(c, {})
        assert [l for l, _ in c.texts] == ["canonical Apache-2.0 WITH LLVM-exception text"], c.texts
        stops(crate("bare-mit", "MIT", {}), {}, "ships no licence file")
        stops(crate("bare-and", "MIT AND Apache-2.0", {}), {}, "ships no licence file")
        # expect guards an extra text.
        stops(crate("pinned", "MIT", {"LICENSE": m, "up/v.h": "VERSION 2"}),
              {"pinned": {"expect": [["up/v.h", "VERSION 1"]],
                          "extra": ["LICENSE"]}},
              "expects up/v.h")
        stops(crate("typo", "MIT", {"LICENSE": m}), {"typo": {"inclde": []}}, "unknown key")
    assert offered_licences("MIT/Apache-2.0") == ["MIT", "Apache-2.0"]
    assert offered_licences("(MIT OR Apache-2.0) AND Unicode-3.0") == [
        "(MIT OR Apache-2.0) AND Unicode-3.0"]
    assert key_of("a  b\n c") == key_of("a b c")
    # --sbom adds each embedded component once, under the crate that embeds it.
    with tempfile.TemporaryDirectory() as tmp:
        sbom = Path(tmp) / "s.cdx.json"
        sandbox = "path+file:///w/crates/mqtt-wasm-sandbox#1.0.0"
        sbom.write_text(json.dumps({"bomFormat": "CycloneDX", "components": [],
                                    "dependencies": [{"ref": sandbox, "dependsOn": []}]}))
        m = load_manifest()
        want = sum(1 for e in m["components"] if e.get("sbom") and "mqttd" in e["used_by"])
        assert want >= 2, want
        assert add_to_sbom(sbom, "mqttd", m) == want
        assert add_to_sbom(sbom, "mqttd", m) == 0
        assert add_to_sbom(sbom, "mqtt-bridge", m) == 0
        d = json.loads(sbom.read_text())
        assert len(d["components"]) == want
        assert len(d["dependencies"][0]["dependsOn"]) == want
        assert all(c["licenses"][0]["expression"] for c in d["components"])
    # Every component's pin and texts resolve in this tree.
    collect_components(load_manifest())
    print("self-test: ok")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--out", help="where to write the notices ('-' for stdout)")
    ap.add_argument("--no-fetch", action="store_true",
                    help="skip `cargo fetch --locked` (every crate must already be fetched)")
    ap.add_argument("--sbom", help="a CycloneDX SBOM to add the embedded components to, in place")
    ap.add_argument("--binary", help="with --sbom: the shipped binary the SBOM describes")
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args()
    try:
        if args.self_test:
            self_test()
            return 0
        if args.sbom:
            if args.binary not in {a for a, _, _ in ARTIFACTS}:
                ap.error("--sbom needs --binary, one of the shipped binaries")
            n = add_to_sbom(Path(args.sbom), args.binary, load_manifest())
            print(f"{args.sbom}: added {n} embedded component(s)", file=sys.stderr)
            return 0
        if not args.out:
            ap.error("--out is required")
        text = generate(fetch=not args.no_fetch)
    except Stop as e:
        print(f"gen-third-party-notices: {e}", file=sys.stderr)
        return 1
    if args.out == "-":
        sys.stdout.write(text)
    else:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(text)
        print(f"wrote {args.out} ({len(text.encode())} bytes)", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
