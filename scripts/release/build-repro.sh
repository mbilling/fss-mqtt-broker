#!/usr/bin/env bash
# Reproducible release build of the shipped binaries — mqttd, mqtt-bridge, mqttui,
# and mqttd-operator (ADR 0045 T2; operator added by ADR 0055 T8).
#
# This is THE build recipe: the release workflow runs it, and a third party
# verifying a release runs the *same* script against the same tag. Same tag +
# same target + this script => byte-identical binary. That is what makes the
# published checksum and cosign signature meaningful — anyone can regenerate the
# bytes and confirm they match.
#
# Determinism comes from four things, all fixed here:
#   1. rustc pinned by rust-toolchain.toml (channel 1.97.0).
#   2. Cargo.lock pinned (--locked): the exact dependency graph, no resolution.
#   3. Path remapping: absolute build/registry paths are rewritten to fixed
#      logical roots so the binary does not embed the machine it was built on.
#   4. SOURCE_DATE_EPOCH pinned to the commit time, and incremental compilation
#      off, so nothing time- or cache-dependent leaks in.
#   5. The jq module the broker embeds (the rule engine's jq(), ADR 0086) is BUILT
#      HERE, from source tarballs pinned by sha256 with a compiler pinned by sha256,
#      under target/ so that a clean rebuild builds it again — and the broker's build
#      refuses any file but the one whose hash the tree records.
#
# codegen-units=1 and lto=thin are already set in [profile.release] (Cargo.toml).
#
# We build for the fully-static *musl* targets: the binary carries no libc, so it
# runs on any Linux (no glibc-version skew between the build host and the runtime
# image) and ships in a `distroless/static` / scratch image. Static linking also
# removes the dynamic loader from the attack surface — the security posture the
# broker demands of itself.
#
# Usage: scripts/release/build-repro.sh <rust-target-triple>
#   e.g. scripts/release/build-repro.sh x86_64-unknown-linux-musl
#
# Prints the path to the built binary on stdout (last line).
set -euo pipefail

TARGET="${1:?usage: build-repro.sh <rust-musl-target-triple>}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$REPO_ROOT"

CARGO_HOME_DIR="${CARGO_HOME:-$HOME/.cargo}"

# Commit time is the single source of "now" for the build — deterministic for a
# given tag, independent of when the build runs.
SOURCE_DATE_EPOCH="$(git log -1 --pretty=%ct)"
export SOURCE_DATE_EPOCH

# Rewrite absolute paths to fixed logical roots so build-machine paths never
# reach the binary; strip symbols; force fully-static CRT linkage. Order matters
# in the remap list: longer prefixes first.
export RUSTFLAGS="--remap-path-prefix=${CARGO_HOME_DIR}=/cargo --remap-path-prefix=${REPO_ROOT}=/build -C strip=symbols -C target-feature=+crt-static"

# The C dependency (aws-lc-rs) needs a musl C compiler. `musl-tools`
# provides `musl-gcc` for the *native* arch, so each arch builds on its own
# native runner (no cross-toolchain). Point the target's CC at it, e.g.
# CC_x86_64_unknown_linux_musl=musl-gcc.
export "CC_${TARGET//-/_}=${CC_MUSL:-musl-gcc}"

# No incremental artifacts, no build-time locale/tz surprises.
export CARGO_INCREMENTAL=0
export LC_ALL=C
export TZ=UTC

echo "reproducible build: target=${TARGET} SOURCE_DATE_EPOCH=${SOURCE_DATE_EPOCH}" >&2

rustup target add "$TARGET" >&2 2>/dev/null || true

# Both shipped binaries, built under the same recipe so both are reproducible and
# both can be verified the same way. The bridge is a SEPARATE process by design
# (ADR 0025: its own identity, credentials and failure domain), so it is a second
# binary and a second image rather than a second entrypoint into the broker's.
PACKAGES=("${@:2}")
if [ "${#PACKAGES[@]}" -eq 0 ]; then
  PACKAGES=(mqttd mqtt-bridge)
fi

# ── the jq module (ADR 0086 D4, D11) ─────────────────────────────────────────
#
# The broker's jq() is EMQX's jq, C compiled to WebAssembly, run in a sandbox. The
# module is not in the repository: it is built here, every time, from the two source
# tarballs build.sh names (each checked against its sha256) with zig 0.16.0 (fetched
# by fetch-zig.sh and checked against ITS sha256; `ZIG=…` names one you already
# have, of that version). The result is byte-reproducible across hosts, and
# crates/mqtt-wasm-sandbox/build.rs embeds it only if its sha256 is the one in
# jq-module/jq.wasm.sha256 — so the module inside a release binary is exactly the one
# anyone gets from this commit, and a release cannot be cut without it
# (MQTTD_JQ_WASM_REQUIRED). It lives under target/, which the reproducibility proof
# cleans, so the second build of that proof builds the module a second time too.
needs_jq=0
for pkg in "${PACKAGES[@]}"; do
  case "$pkg" in mqttd | mqttd-fips) needs_jq=1 ;; esac
done
if [ "$needs_jq" = 1 ]; then
  JQ_DIR="${REPO_ROOT}/target/jq-module"
  JQ_SRC="${REPO_ROOT}/crates/mqtt-wasm-sandbox/jq-module"
  mkdir -p "$JQ_DIR"
  if [ -z "${ZIG:-}" ]; then
    ZIG="$("$JQ_SRC/fetch-zig.sh" "$JQ_DIR/zig" | tail -n 1)"
  fi
  ZIG="$ZIG" JQ_WASM_WORK="$JQ_DIR/work" "$JQ_SRC/build.sh" "$JQ_DIR/jq.wasm" >&2
  JQ_WANT="$(cut -d' ' -f1 "$JQ_SRC/jq.wasm.sha256")"
  JQ_GOT="$(sha256sum "$JQ_DIR/jq.wasm" | cut -d' ' -f1)"
  if [ "$JQ_GOT" != "$JQ_WANT" ]; then
    echo "jq module: built sha256 $JQ_GOT, the tree records $JQ_WANT" >&2
    exit 1
  fi
  echo "jq module: sha256 $JQ_GOT (the recorded build)" >&2
  # The licence texts of what zig links into the module (licenses/texts/zig-0.16.0/,
  # printed in THIRD-PARTY-NOTICES by scripts/release/gen-third-party-notices.py) were
  # taken from zig's source at its 0.16.0 release commit. Compare them with the zig the
  # module was just built with: a text that differs stops the release rather than
  # shipping notices for code that is not in it. A file the distribution leaves out is
  # reported, not refused: the source commit remains the reference for it.
  ZIG_ROOT="$(dirname "$(readlink -f "$(command -v "$ZIG")")")"
  for pair in \
    "LICENSE:LICENSE" \
    "lib/libc/wasi/LICENSE:wasi-libc-LICENSE" \
    "lib/libc/wasi/LICENSE-MIT:wasi-libc-LICENSE-MIT" \
    "lib/libc/wasi/libc-top-half/musl/COPYRIGHT:musl-COPYRIGHT" \
    "lib/libc/wasi/libc-bottom-half/cloudlibc/LICENSE:wasi-libc-cloudlibc-LICENSE" \
    "lib/libc/wasi/fts/musl-fts/COPYING:wasi-libc-musl-fts-COPYING"; do
    shipped="$ZIG_ROOT/${pair%%:*}"
    ours="${REPO_ROOT}/licenses/texts/zig-0.16.0/${pair##*:}"
    if [ ! -f "$shipped" ]; then
      echo "jq module: zig carries no ${pair%%:*}; notices keep the source commit's text" >&2
    elif ! cmp -s "$shipped" "$ours"; then
      echo "jq module: ${ours#"$REPO_ROOT/"} differs from zig's ${pair%%:*}" >&2
      exit 1
    fi
  done
  export MQTTD_JQ_WASM="$JQ_DIR/jq.wasm"
  export MQTTD_JQ_WASM_REQUIRED=1
fi
for pkg in "${PACKAGES[@]}"; do
  if [ "$pkg" = "mqttd-fips" ]; then
    # The FIPS variant (ADR 0068 T4): the same broker built with the validated
    # AWS-LC module. An ISOLATED target dir (still under target/, so the repro
    # proof's `cargo clean` covers it) keeps the feature-flagged build from
    # overwriting the standard binary's path — order-independent by construction.
    #
    # The FIPS module's entropy code includes Linux kernel UAPI headers
    # (linux/random.h), which Debian's musl-gcc wrapper keeps off its include
    # path by design. Kernel UAPI headers are libc-agnostic, so append the
    # distro's header dirs with -idirafter: musl's own headers always win, and
    # only the kernel interfaces resolve from the glibc locations.
    KERNEL_INC="-idirafter /usr/include/$(uname -m)-linux-gnu -idirafter /usr/include"
    CFLAGS_VAR="CFLAGS_${TARGET//-/_}"
    export "${CFLAGS_VAR}=${!CFLAGS_VAR:-} ${KERNEL_INC}"
    cargo build --release --locked --target "$TARGET" -p mqttd --features fips \
      --target-dir "${REPO_ROOT}/target/fips-build" >&2
    mkdir -p "${REPO_ROOT}/target/${TARGET}/release"
    cp "${REPO_ROOT}/target/fips-build/${TARGET}/release/mqttd" \
       "${REPO_ROOT}/target/${TARGET}/release/mqttd-fips"
  elif [ "$pkg" = "mqttui" ]; then
    # mqttui is a SEPARATE workspace with its own lockfile (ADR 0056 §1) — the boundary is
    # the lockfile, so that a terminal UI's dependency tree can never reach the broker's.
    # It is therefore built through its own manifest, which is what makes `--locked` bind
    # to *its* lock rather than the broker's. Same recipe otherwise: same rustc, same
    # remapping, same SOURCE_DATE_EPOCH, so it is reproducible and verifiable identically.
    cargo build --release --locked --target "$TARGET" \
      --manifest-path tools/mqttui/Cargo.toml >&2
  else
    cargo build --release --locked --target "$TARGET" -p "$pkg" >&2
  fi
done

# ── optional: a matching SYMBOLS build of the broker (BUILD_SYMBOLS=1) ───────
#
# `perf` on a broker host reports bare addresses, because the shipped binary is
# stripped (`-C strip=symbols` above). That is the right default — the artifact
# stays small and its bytes stay verifiable — but it means the one place we can
# profile the real workload is the one place we cannot read a profile.
#
# So build the broker a SECOND time, identically except that `-C debuginfo=2`
# replaces `-C strip=symbols`. Debug info does not change code generation: it
# adds DWARF sections beside the same instructions. The check below PROVES that
# for each build rather than asserting it — if the executable sections ever
# differ, the symbols binary is not a faithful stand-in for the shipped one and
# this fails rather than shipping something misleading.
#
# The shipped artifact is untouched: it is built by the loop above, from its own
# target dir, and is not re-linked here.
if [ "${BUILD_SYMBOLS:-0}" = 1 ]; then
	SYM_DIR="${REPO_ROOT}/target/symbols-build"
	(
		export RUSTFLAGS="--remap-path-prefix=${CARGO_HOME_DIR}=/cargo --remap-path-prefix=${REPO_ROOT}=/build -C debuginfo=2 -C target-feature=+crt-static"
		cargo build --release --locked --target "$TARGET" -p mqttd --target-dir "$SYM_DIR" >&2
	)
	SYM_BIN="${SYM_DIR}/${TARGET}/release/mqttd"
	SHIPPED="${REPO_ROOT}/target/${TARGET}/release/mqttd"

	# Same instructions, or this is not a stand-in. Compare the executable
	# section's contents, not the whole file: the symbols build legitimately
	# carries extra DWARF sections and therefore a different size and layout.
	need() { command -v "$1" >/dev/null || { echo "BUILD_SYMBOLS needs $1" >&2; exit 1; }; }
	need objcopy
	need sha256sum
	for b in "$SHIPPED" "$SYM_BIN"; do
		objcopy -O binary --only-section=.text "$b" "${b}.text.bin"
	done
	a="$(sha256sum "${SHIPPED}.text.bin" | cut -d' ' -f1)"
	b="$(sha256sum "${SYM_BIN}.text.bin" | cut -d' ' -f1)"
	rm -f "${SHIPPED}.text.bin" "${SYM_BIN}.text.bin"
	if [ "$a" != "$b" ]; then
		# Not fatal. A twin that does not describe the shipped code is useless, so it
		# is not produced — but a profiling CONVENIENCE must never block a release
		# that carries real fixes. The absence is loud here and the staging step
		# treats the file as optional.
		#
		# This fires in practice: `-C debuginfo=2` was assumed to be codegen-neutral
		# (it adds DWARF sections beside the same instructions) and on
		# aarch64-unknown-linux-musl it is NOT — the executable sections differ.
		# Debug info can change LLVM's decisions, so the assumption was wrong and
		# this check is what caught it rather than a mismatched twin shipping.
		echo "BUILD_SYMBOLS: .text differs between the shipped and symbols builds" >&2
		echo "  shipped $a" >&2
		echo "  symbols $b" >&2
		echo "  NOT producing mqttd-symbols for ${TARGET}: it would describe different" >&2
		echo "  instructions from the ones that ship, which is worse than shipping none." >&2
	else
		cp "$SYM_BIN" "${REPO_ROOT}/target/${TARGET}/release/mqttd-symbols"
		echo "BUILD_SYMBOLS: .text identical ($a) — mqttd-symbols is a faithful stand-in" >&2
	fi
fi

# stdout stays the broker path: callers (and RELEASING.md) treat this script's
# output as "the binary to checksum", and quietly changing that would break them.
echo "${REPO_ROOT}/target/${TARGET}/release/mqttd"
