# Licences of the third-party material

mqttd is licensed under the [Apache License 2.0](../LICENSE): every crate, binary and
image. This directory is about everything else: the code of other people that is
compiled into the binaries, and the few third-party files kept in this tree. Each keeps
its own licence, and most of those licences ask whoever redistributes it to pass the
licence text and the copyright notices along.

## What ships with every release

| Where | What |
|---|---|
| GitHub Release assets | `LICENSE` and `THIRD-PARTY-NOTICES-X.Y.Z.txt`, beside the binaries, cosign-signed like every asset |
| Each container image | `/usr/share/doc/<binary>/LICENSE` and `/usr/share/doc/<binary>/THIRD-PARTY-NOTICES.txt` (`mqttd`, `mqtt-bridge`, `mqttd-operator`) |
| The base image | gcr.io/distroless/static-debian12 keeps its Debian packages' copyright files under `/usr/share/doc/<package>/copyright` |

`THIRD-PARTY-NOTICES.txt` covers the four release binaries (mqttd, mqttd-fips,
mqtt-bridge, mqttd-operator) on both release targets, and names which binaries contain
each component. It is generated, never edited:

```sh
python3 scripts/release/gen-third-party-notices.py --out dist/THIRD-PARTY-NOTICES.txt
```

The generator ([scripts/release/gen-third-party-notices.py](../scripts/release/gen-third-party-notices.py))
reads what each binary contains from `cargo tree` over `Cargo.lock`, and each crate's
licence files from the crate as cargo fetched it. It is not committed: the lockfile moves
every week, so the release generates the file from its own tag, and CI runs the generator
on every change (the `supply-chain` job). It stops, and CI fails, when:

- a crate ships no licence file and its licence has a copyright line of its own (for
  Apache-2.0 the canonical text is the whole licence, so the generator stands in with it);
- a crate holds a licence file below its root that [notices.toml](notices.toml) does not
  classify. Such files belong to code the crate bundles (AWS-LC, PCRE2, zlib, liblz4,
  mimalloc), and each is either `include`d, because that code is compiled in, or `ignore`d;
- a crate's licence files hold no licence text, only words pointing at it (granit-parser
  keeps its texts in `.licenses/`, which `notices.toml` includes);
- a pin that a hand-kept entry was checked against moves: the jq module's sources and zig
  version in `crates/mqtt-wasm-sandbox/jq-module/build.sh`, PCRE2's version inside
  `pcre2-sys`, or the Rust toolchain in `rust-toolchain.toml`.

When it stops, read what changed, fetch the new licence files from the upstream at the
exact version, put them under `texts/` and update `notices.toml`.

### What cargo cannot see

The broker embeds a WebAssembly module built from C by
`crates/mqtt-wasm-sandbox/jq-module/build.sh` ([ADR 0086](../docs/adr/0086-wasm-rule-functions.md)).
Its parts and their licence texts, each fetched at the pinned version:

| Component | Version | Licence | Texts |
|---|---|---|---|
| jq (emqx/jqc), with decNumber, dtoa, and code from Heimdal and NetBSD | jq 1.8.1, `4c60b10` | MIT, ICU, BSD-2-Clause, dtoa notice | [texts/jq-1.8.1/COPYING](texts/jq-1.8.1/COPYING), and decNumber's own copyright lines in [DECNUMBER-COPYRIGHT](texts/jq-1.8.1/DECNUMBER-COPYRIGHT) |
| Oniguruma | 6.9.10, `4ef8920` | BSD-2-Clause | [texts/oniguruma/COPYING](texts/oniguruma/COPYING), and two sources' further copyright holders in [OTHER-COPYRIGHT-HOLDERS](texts/oniguruma/OTHER-COPYRIGHT-HOLDERS) |
| emqx/jq, whose NIF `jq-module/shim.c` follows | v0.4.1 | Apache-2.0, Copyright 2021, Shawn | [texts/emqx-jq-0.4.1/LICENSE](texts/emqx-jq-0.4.1/LICENSE) |
| wasi-libc, with parts of musl, cloudlibc and musl-fts | as bundled by zig 0.16.0 | MIT (one of its three), BSD-2-Clause, BSD-3-Clause | [texts/zig-0.16.0/](texts/zig-0.16.0/) |
| zig's compiler-rt and C library functions | zig 0.16.0 | MIT | [texts/zig-0.16.0/LICENSE](texts/zig-0.16.0/LICENSE) |

Every release binary is also a static `*-linux-musl` build, so it carries what the
pinned Rust toolchain links in, which `cargo tree` does not list either:

| Component | Version | Licence | Texts |
|---|---|---|---|
| The Rust standard library (std, core, alloc, compiler_builtins and their dependencies), with LLVM's libunwind | Rust 1.97.0 | MIT OR Apache-2.0, with parts under Unicode-3.0, MIT (libm) and other terms | [texts/rust-1.97.0/COPYRIGHT-library.txt](texts/rust-1.97.0/COPYRIGHT-library.txt) (the toolchain's own `COPYRIGHT-library.html` as text), compiler_builtins' and libm's licences beside it, [texts/spdx/Unicode-3.0.txt](texts/spdx/Unicode-3.0.txt) |
| musl libc | 1.2.5, as Rust 1.97.0 builds it | MIT | [texts/musl-1.2.5/COPYRIGHT](texts/musl-1.2.5/COPYRIGHT) |

The zig texts were taken from zig's source at its 0.16.0 release commit
(`24fdd5b7a4c1c8b5deb5b56756b9dbc8e08c86a8`). `scripts/release/build-repro.sh` compares
them with the zig each release builds the module with, and stops the release if one
differs. The broker's SBOM lists jq and Oniguruma too, with CPEs, so a vulnerability
scanner matches their advisories against mqttd.

`texts/pcre2-10.46/LICENCE.md` is PCRE2's licence, which the `pcre2-sys` crate compiles
in without carrying it. `texts/spdx/Unicode-3.0.txt` goes with PCRE2, Oniguruma and Rust's
`core`, whose Unicode tables are generated from Unicode data.
`texts/spdx/Apache-2.0-WITH-LLVM-exception.txt` is the canonical text the generator stands
in with for a crate under that licence that ships no file. `texts/erlang-otp-28/COPYRIGHT`
lists the Ericsson notices of the Erlang/OTP files the rule engine translates (below).

### The FIPS variant

mqttd-fips contains AWS-LC's FIPS module, part of which is under the OpenSSL and SSLeay
licences. They ask that advertising which mentions the software's features or use carries
these acknowledgments, which the notices also print:

> This product includes software developed by the OpenSSL Project for use in the OpenSSL
> Toolkit. (http://www.openssl.org/)
>
> This product includes cryptographic software written by Eric Young (eay@cryptsoft.com).
>
> This product includes software written by Tim Hudson (tjh@cryptsoft.com).

CI's licence gate (`cargo deny check`, [deny.toml](../deny.toml)) checks the dependency
graph with every feature on, so this module is checked as well. `OpenSSL` is allowed for
aws-lc-fips-sys alone, so another crate under that licence fails the gate until its
acknowledgments are tracked the same way.

## Third-party files in this tree

Each carries its notice where it stands. The first four rows are not compiled into a
release binary: they ship with the source, and in the mqttui examples bundle, which copies
`demo/` and `scripts/migrate/`. The last two are compiled into mqttd, so the release
notices carry them as well.

| Files | Origin | Licence | Notice |
|---|---|---|---|
| `demo/playground/web/mqtt.min.js` | MQTT.js 5.15.1 from npm, unmodified, an esbuild bundle of 45 more packages | MIT, ISC, BSD-3-Clause, Apache-2.0 | every licence and copyright line in `mqtt.min.js.LICENSE.txt` beside it |
| `scripts/migrate/fixtures/emqx-5.8.9-vendor-verbatim.conf`, `emqx-acl-5.8.9.conf`, and the vendor parts of `emqx-5.8.9.conf` and `emqx-acl-documented-examples.conf` | EMQX v5.8.9 (`a8319fe2`), `rel/config/examples/` and `apps/emqx_auth/etc/acl.conf` | Apache-2.0 | each header; EMQX's NOTICE is `NOTICE.emqx-v5.8.9` beside them |
| `scripts/migrate/fixtures/hivemq-2026.5-*.xml` (vendor parts) | HiveMQ Community Edition 2026.5 configuration samples | Apache-2.0, Copyright 2019-present HiveMQ GmbH | the vendor's header, kept in each file |
| `scripts/migrate/fixtures/hivemq-credentials-4.6.16.xml` | hivemq-file-rbac-extension 4.6.16, the README's example | Apache-2.0 | the extension's NOTICE, in the file's header |
| `crates/mqtt-rules/src/funcs/{erl_string,io_format,re}.rs`, `erlang_replacement` in `funcs.rs`, and three functions in `num.rs` | Rust translations of Erlang/OTP's `string.erl`, `io_lib_format.erl`, `io_lib.erl`, `io_lib_pretty.erl` and `re.erl`, and of the runtime's `erl_sys_common_misc.c` and `big.c` (maint-28) | Apache-2.0, Copyright Ericsson AB | each file's header; also in the release notices |
| `crates/mqtt-wasm-sandbox/jq-module/shim.c` | follows emqx/jq v0.4.1's NIF | Apache-2.0, Copyright 2021, Shawn | its header; also in the release notices |

Everything else under `scripts/migrate/fixtures/` was written here, and each header says so.
The rule engine's EMQX compatibility tests (`crates/mqtt-rules/src/tests.rs`,
`tests_emqx_examples.rs`) use EMQX's documented examples as facts, an expression and its
value; emqx/emqx-docs carries no licence file, and no documentation prose is copied
beyond short quotations, each attributed where it stands.
