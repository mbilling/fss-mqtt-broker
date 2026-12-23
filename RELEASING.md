# Releasing mqttd

A release is a **signed, annotated semver tag** and nothing else. Pushing
`vX.Y.Z` triggers [`.github/workflows/release.yml`](.github/workflows/release.yml),
which builds, signs, and publishes everything **from the tagged commit alone**
(ADR 0045). This document is the runbook for cutting a release and the reference
for **verifying** one.

## What a release contains

Every release publishes, for the tagged commit:

- **Reproducible binaries** — `linux/amd64` and `linux/arm64`, each with a
  `.sha256` checksum. Anyone can rebuild the tag and get byte-identical output
  (see [Verifying](#verifying-a-release)).
- **A reproducible bridge binary** — `mqtt-bridge`, both targets, checksummed and
  signed exactly like the broker's. The boundary bridge (ADR 0025) used to ship in
  no artifact at all, so running it meant building from source.
- **Three hardened container images** — `ghcr.io/mbilling/fss-mqtt-broker:X.Y.Z`,
  `ghcr.io/mbilling/fss-mqtt-broker-bridge:X.Y.Z`, and
  `ghcr.io/mbilling/fss-mqtt-broker-operator:X.Y.Z` (each also `:latest` for a
  non-prerelease), distroless/static (fully-static musl binaries), non-root,
  multi-arch. NOTE the image tag carries **no `v`** — `:0.9.1`, cut by git tag
  `v0.9.1` (the deploy artifacts pin the image form; `scripts/check-deploy-image-pin.sh`
  holds the two forms together). The bridge is a **separate image**, not a second
  entrypoint into the broker's: it is a separate process with its own identity,
  credentials and failure domain, usually deployed where the broker is not. The
  operator (ADR 0055 T8) likewise: a control-plane reconciler installed by its own
  chart (`deploy/helm/mqttd-operator`), not something every broker pod should carry.
- **A reproducible `mqttd-operator` binary** — both targets, checksummed and signed
  like the others; the operator image contains exactly this binary.
- **No `mqttui` binary since 1.3.0.** `mqttui` is not built or released since
  2026-10-31: [ADR 0056](docs/adr/0056-mqttui.md) is deprecated until its remake. Its
  source stays under `tools/mqttui/`, unbuilt by CI, and 1.2.0 is the last release that
  ships it.
- **No symbols twin, currently.** `scripts/release/build-repro.sh` can build one
  (`BUILD_SYMBOLS=1`) — the same tag with `-C debuginfo=2` where the shipped
  binary uses `-C strip=symbols` — and it verifies the twin's executable section
  hashes identically to the shipped binary's before emitting it. On **both**
  published targets that check fails, so no twin is produced and the release does
  not build one.

  The reason is the comparison itself: those two builds differ in *two* ways
  (strip removed, debug info added), and debug info is not codegen-neutral. A
  faithful twin has to come from ONE compilation — build with debug info, then
  strip a copy to ship — which changes how the shipped binary is produced and is
  therefore a deliberate decision rather than a build-flag tweak. Tracked
  separately; until then `perf` on a broker host reports bare addresses.

- **Keyless signatures** — every release asset (the binaries, checksums, SBOMs,
  `LICENSE` and the third-party notices) is cosign-signed via GitHub OIDC (no
  long-lived key); the image is cosign-signed by digest. All signatures are recorded in the public Rekor transparency log.
- **Build provenance** — SLSA build-provenance attestations for the binaries and
  the image (what commit, workflow, and inputs produced them).
- **An SBOM per binary** — CycloneDX `sbom-X.Y.Z.cdx.json`, `sbom-bridge-X.Y.Z.cdx.json`
  and `sbom-operator-X.Y.Z.cdx.json`, each enumerating only *its* transitive graph, so the
  bridge's dependencies are not implied to be in the broker image or vice versa. Attached to
  the release and to the matching image. The broker's SBOM also lists the C code inside its
  jq module (jq and Oniguruma), which cargo cannot see.
- **The licence and the third-party notices** — `LICENSE` and `THIRD-PARTY-NOTICES-X.Y.Z.txt`
  beside the binaries, signed like every other asset, and the same two files in each image
  under `/usr/share/doc/<binary>/`. The notices carry the licence texts and copyright notices
  of everything compiled into the four binaries: every crate in `Cargo.lock` they link, the
  Rust standard library and musl libc the static toolchain adds, and the C code of the jq
  module. They are generated from the tag's tree by `scripts/release/gen-third-party-notices.py`
  ([licenses/README.md](licenses/README.md)), which CI runs on every change, so a dependency
  whose licence it cannot resolve fails CI before a release.

The release commit must also pass the **supply-chain audit** (`cargo deny` +
`cargo audit`) — it is the first gate in the pipeline.

## Versioning

Versions follow [ADR 0039](docs/adr/0039-versioning-and-upgrade-policy.md):

- **`0.x` (pre-1.0):** breaking wire/schema changes are allowed on a MINOR bump.
  Ship `0.x` now — it is how the broker gets its first users and feedback.
- **`1.0.0` is the compatibility commitment.** The tag that becomes `1.0.0` is
  the one that freezes the wire and schema per
  [ADR 0038](docs/adr/0038-prerelease-compatibility-freeze.md). Cutting it is a
  deliberate, reviewed decision — not just the next increment.
- **Pre-release tags** (`vX.Y.Z-rc.1`, any tag with a hyphen) are published as
  GitHub pre-releases and do **not** move the `:latest` image tag.

### The stability contract and its oracles (ADR 0058)

From `1.0.0`, [ADR 0058](docs/adr/0058-one-dot-zero-stability-contract.md) promises
**upgrade-in-place, never wipe-and-rejoin**. Two mechanisms enforce it, and a release is
not cut unless both are green:

- **Disk:** every store opens through `schema::gate_or_migrate` with a migration registry.
  A schema bump that lands without its `MigrationStep` fails each store's
  `the_migration_registry_covers_the_contract_range` test in CI — so the disk contract
  cannot be broken by omission.
- **Wire:** the nightly two-binary rolling-upgrade test (`cluster_upgrade.rs`,
  `BASELINE_REF`) is the **wire oracle**. **`BASELINE_REF` pins to the previous release
  and advances only along ADR 0039's skew policy** — the previous minor within a major,
  the previous major's *gateway minor* across a major boundary. A reshape that breaks
  the roll turns the nightly red before it can reach a tag.

The `1.0.0` cut (0058-T5) is done: every store's `MIGRATE_FLOOR` is a pinned literal
(the four broker stores and the bridge spool), `BASELINE_REF` points at the previous
release, and the wipe-and-rejoin language in this file and the README reads as the
contract above. **When cutting each subsequent release**: advance `BASELINE_REF` to the
release just tagged, and if the release bumped a `SCHEMA_VERSION`, its `MigrationStep`
must already be in the registry (the coverage tests refuse the bump without it).

## Cutting a release

1. **Pick the version** and make sure `main` is green (CI, nightly tier).
2. **Bump `version`** in the workspace `Cargo.toml` (`[workspace.package]`) to
   `X.Y.Z`, commit, and merge to `main`. `tools/mqttui/Cargo.toml` stays as it is:
   `mqttui` is a separate workspace that is not released while ADR 0056 is deprecated.

   When the release changes what an operator has to know (a MINOR that raises
   `proto_max`, new configuration, a client-visible behaviour), write
   `docs/release-notes/X.Y.Z.md` in the same commit: what is new and what an upgrade
   needs. The pipeline appends that file to the text of the GitHub Release it creates
   (step 6), so the notes are reviewed with the release commit and published from the
   tag. A release without the file gets the generated text alone.
3. **Confirm the readiness checklist** in
   [ADR 0044](docs/adr/0044-release-readiness-assurance.md) is satisfied — the
   release is gated on it.
4. **Re-stamp the versioned claims documents** (ADR 0067 T4): the "Verified
   against" headers in `docs/THREAT-MODEL.md`, `docs/HARDENING.md`,
   `docs/AUDIT-SCHEMA.md` and `docs/compliance/*.md` are re-verified against the
   release and re-dated — a claims document that drifts from the product is a
   liability, so drift is a doc bug, fixed before the tag.
5. **Tag and push** an annotated, signed tag on the release commit:

   ```sh
   git tag -s -a v0.1.0 -m "mqttd 0.1.0"
   git push origin v0.1.0
   ```

   > `-s` signs the tag with your git signing key; the pipeline's artifact
   > signing is separate (keyless cosign) and always runs.

6. **Watch the `Release` workflow.** On success it has: pushed the multi-arch
   image, signed every asset, attested provenance, generated the SBOM, and
   created the GitHub Release with all assets attached.
7. **Sanity-check** by running the [verify steps](#verifying-a-release) against
   the published release yourself.
8. **No `mqttui` publish.** The manual crates.io publish of `mqttui` that used to close a
   release is suspended with ADR 0056 (deprecated 2026-10-31): no new `mqttui` version goes
   to crates.io until the remake's ADR says how it ships.

If the workflow fails, fix forward on `main` and cut the next patch tag — a tag
is immutable; never force-move a published one.

## Verifying a release

You need [`cosign`](https://github.com/sigstore/cosign) and the toolchain in
[`rust-toolchain.toml`](rust-toolchain.toml). Set:

```sh
VERSION=0.1.0
REPO=mbilling/fss-mqtt-broker
IDENTITY="https://github.com/${REPO}/.github/workflows/release.yml@refs/tags/v${VERSION}"
ISSUER="https://token.actions.githubusercontent.com"
```

### 1. Verify a binary's signature and checksum

```sh
NAME=mqttd-${VERSION}-x86_64-unknown-linux-musl
# ...download NAME, NAME.sha256, NAME.sig, NAME.pem from the release...

cosign verify-blob "$NAME" \
  --certificate "${NAME}.pem" \
  --signature "${NAME}.sig" \
  --certificate-identity "$IDENTITY" \
  --certificate-oidc-issuer "$ISSUER"

sha256sum -c "${NAME}.sha256"
```

> On **cosign 3.x**, `--certificate` and `--signature` print a deprecation notice
> pointing at `--bundle`. They still work and still verify; the release publishes
> the separate `.pem`/`.sig` files these flags expect. Expect to revisit this when
> cosign removes them.

### 2. Reproduce the binary yourself (the strongest check)

The build is byte-reproducible. Rebuild the tag and confirm the checksum matches
what the release published:

```sh
git clone https://github.com/${REPO} && cd fss-mqtt-broker
git checkout v${VERSION}
scripts/release/build-repro.sh x86_64-unknown-linux-musl
sha256sum -c "path/to/${NAME}.sha256"   # same hash as the release
```

Same tag + same target + this script ⇒ the same bytes, on any machine. The
determinism recipe (pinned toolchain, locked deps, path remapping,
`SOURCE_DATE_EPOCH`) lives in
[`scripts/release/build-repro.sh`](scripts/release/build-repro.sh).

The broker carries one thing that is not Rust: the WebAssembly module behind the rule
engine's `jq()` (EMQX's jq, C; [ADR 0086](docs/adr/0086-wasm-rule-functions.md)). It is
not in the repository. The same script builds it first, from two source tarballs and a
compiler (zig 0.16.0, downloaded from ziglang.org) each checked against a sha256 in the
tree, and the broker's build embeds it only when its own sha256 is the one recorded in
`crates/mqtt-wasm-sandbox/jq-module/jq.wasm.sha256`. So the module is covered by the
same rebuild: the release notes state its hash and the source commits, and
`crates/mqtt-wasm-sandbox/jq-module/build.sh` alone reproduces it on Linux or macOS.
Set `ZIG=/path/to/zig` (0.16.0) to use a compiler you already have.

### 3. Verify the container image

```sh
cosign verify "ghcr.io/${REPO}:${VERSION}" \
  --certificate-identity "$IDENTITY" \
  --certificate-oidc-issuer "$ISSUER" | jq .

# Provenance attestation (attached to the image in the registry).
# NOTE: the type is `slsaprovenance1`, not `slsaprovenance` — the bare name is
# cosign's alias for SLSA v0.2, while this pipeline emits v1, so the shorter
# spelling fails with "none of the attestations matched the predicate type".
cosign verify-attestation "ghcr.io/${REPO}:${VERSION}" \
  --type slsaprovenance1 \
  --certificate-identity "$IDENTITY" \
  --certificate-oidc-issuer "$ISSUER" >/dev/null && echo "provenance OK"
```

### 4. Read the SBOM

The SBOM is attached to the GitHub Release as `sbom-${VERSION}.cdx.json` (with
its own `.sig`/`.pem`, verifiable exactly like a binary in step 1), and to the
image as a **signed attestation**:

```sh
# From the release — verify it, then read it:
cosign verify-blob "sbom-${VERSION}.cdx.json" \
  --certificate "sbom-${VERSION}.cdx.json.pem" \
  --signature "sbom-${VERSION}.cdx.json.sig" \
  --certificate-identity "$IDENTITY" \
  --certificate-oidc-issuer "$ISSUER"
jq '.components | length' "sbom-${VERSION}.cdx.json"   # dependency count

# Or from the image, authenticated in one step:
cosign verify-attestation "ghcr.io/${REPO}:${VERSION}" \
  --type https://cyclonedx.org/bom \
  --certificate-identity "$IDENTITY" \
  --certificate-oidc-issuer "$ISSUER" \
  | jq -r .payload | base64 -d | jq '.predicate.components | length'
```

> Do **not** use `cosign download sbom`. It is deprecated, prints nothing here,
> and — as cosign itself warns — would not authenticate the SBOM even if it did.
> The runbook used to suggest it with a trailing `|| true`, which turned the
> failure into a silent success.

### 5. Read the licence and the third-party notices (from 1.4.0)

`LICENSE` and `THIRD-PARTY-NOTICES-${VERSION}.txt` are release assets, each with its
`.sig`/`.pem`, verifiable exactly like a binary in step 1. Each image carries the same two
files under `/usr/share/doc/<binary>/`; distroless has no shell, so copy them out:

```sh
id=$(docker create "ghcr.io/${REPO}:${VERSION}")
docker cp "$id:/usr/share/doc/mqttd/." image-docs/ && docker rm "$id"
cmp image-docs/THIRD-PARTY-NOTICES.txt "THIRD-PARTY-NOTICES-${VERSION}.txt"
```

`scripts/image-smoke.sh` checks the same files in a locally built image.

## The reproducibility contract

Reproducible builds depend on **not** introducing nondeterminism:

- No `SystemTime::now()`, `Instant::now()`, or RNG in build scripts or `const`
  initializers that reach the binary.
- Dependencies stay pinned (`Cargo.lock` committed; the pipeline builds
  `--locked`).
- The toolchain is pinned in `rust-toolchain.toml`; bumping it is a reviewed
  change that re-baselines reproducibility (the pipeline re-checks byte-identity
  on every release, so a regression fails the release, not a user's verify).
