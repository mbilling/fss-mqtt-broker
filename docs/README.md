# Documentation index

**Verified against `v1.0.16` (2026-09-11).** Every top-level document in `docs/`
is listed here with its stakeholder and one line. An unlisted file fails CI
(ADR 0070 T8 / `scripts/check-readme-facts.py`). Decision records and delivery
progress live under [`adr/`](adr/) and [`delivery/`](delivery/) — they are the
*source* these pages distill, never the thing an external reader is sent to.

The front door is the repository [README](../README.md): why, the evidence in three
charts, a feature matrix, getting started, then links. Every number it states is in
[benchmarks/RIG2-RESULTS.md](benchmarks/RIG2-RESULTS.md) with its method, and
[benchmarks/EVIDENCE.md](benchmarks/EVIDENCE.md) sets them beside the vendors' published figures. The long-form [GUIDE](../GUIDE.md) keeps the
"Start here" persona fork: *evaluate it · run it · build against it · secure and
audit it · contribute*.

## Stakeholder documents

| Document | Stakeholder | One line |
|---|---|---|
| [EVALUATION.md](EVALUATION.md) | Evaluator / decision-maker | One-page "should we run this?" before the comparison matrix. |
| [COMPARISON.md](COMPARISON.md) | Evaluator / decision-maker | Dated competitor matrix (Mosquitto, EMQX, NanoMQ, VerneMQ) with losing cells printed. |
| [SECURED-CLUSTER-TUTORIAL.md](SECURED-CLUSTER-TUTORIAL.md) | Newcomer standing it up | Three-node TLS + mTLS + ACL cluster on Compose, CI-smoked. |
| [CLIENT-GUIDE.md](CLIENT-GUIDE.md) | Application developer | Session/expiry, the emitted reason-code catalogue, flow-control, refusal, worked examples. |
| [OPERATIONS.md](OPERATIONS.md) | Operator / SRE (day 2) | Rotation, backup/restore, shipped alerts with per-alert runbooks. |
| [ADMIN-CLI.md](ADMIN-CLI.md) | Operator / SRE | Every `mqttd --admin` command: connecting, roles, output, exit codes, recipes. |
| [ADMIN-API.md](ADMIN-API.md) | Operator / SRE, tooling author | The authenticated admin API: turning it on, roles, errors, limits, every endpoint. |
| [CONFIGURATION.md](CONFIGURATION.md) | Operator / SRE | Generated `MQTTD_*` / TOML reference; CI-checked against the config code. |
| [SIZING.md](SIZING.md) | Operator / SRE | Capacity arithmetic: what each quota bounds, and what still merely browns out. |
| [TROUBLESHOOTING.md](TROUBLESHOOTING.md) | Operator / SRE | First-deployment failure modes and how to read them. |
| [KUBERNETES.md](KUBERNETES.md) | Kubernetes user | Helm chart READMEs, values reference, `MqttdCluster` CRD. |
| [MIGRATION.md](MIGRATION.md) | Migrator | Per-source entry points (Mosquitto, EMQX, HiveMQ) plus the dual-run cutover. |
| [ROADMAP.md](ROADMAP.md) | Evaluator / contributor | What is planned next and what is not planned, by decision; status lives on the delivery dashboard. |
| [THREAT-MODEL.md](THREAT-MODEL.md) | Security architect | STRIDE over five trust surfaces; every mitigation names the ADR that decided it. |
| [HARDENING.md](HARDENING.md) | Auditor | Checkable L1/L2 baseline: control, knob, default, auditor-runnable verification. |
| [AUDIT-SCHEMA.md](AUDIT-SCHEMA.md) | Auditor / SIEM | Hash-chained audit export: record format, kinds, boundary invariant, verifier. |
| [ARCHITECTURE.md](ARCHITECTURE.md) | Contributor | Binary module map and hub seams, promoted from `main.rs` / ADR 0064. |
| [TEST-PLAN.md](TEST-PLAN.md) | Contributor | Living integration-test strategy and sunshine/darksky catalogue. |
| [CONTRIBUTING-agent.md](CONTRIBUTING-agent.md) | Contributor (agent sessions) | Git/MCP workflow for automated sessions. |
| [BRIDGE.md](BRIDGE.md) | Operator (boundary) | Single-instance vs HA pair topologies for the zone-crossing bridge. |
| [RULES.md](RULES.md) | Application developer / migrator | The rule engine: EMQX-compatible rule SQL, functions (`jq` in a WebAssembly sandbox and functions of your own as modules among them: what they need from the host, their limits and cost), state for rules (what a rule remembers between messages: namespaces, the `kv_*` functions, one node or every node, expiry events, bounds and errors), republish semantics at every QoS, and every difference from EMQX. |
| [RULES-COOKBOOK.md](RULES-COOKBOOK.md) | Application developer | Twenty-three working rule recipes, each a copyable file in `examples/rules/` that a test runs with the real broker binary, seven of them rules that remember (silence, duration, change, a quota beside its billing record, distinct counts, enrichment, an EMQX `kv_store_*` rule); and when `jq` is worth its cost, with the plain rule SQL for the cases where it is not. |
| [../demo/rules/](../demo/rules/README.md) | Application developer / evaluator | The rule engine on realistic data: simulated power plants, homes and cars, 24 rules, and what they derive, replayed by a test. |
| [../demo/rules-live/](../demo/rules-live/README.md) | Application developer / evaluator | The same rules, live: the simulators running without end, each rule's statistics and trace on `$SYS`, and a local page that edits the rules through the admin API while they run (ADR 0084). |
| [INTEGRATION.md](INTEGRATION.md) | Application developer | External consumers (Kafka/webhook/DB) as an ordinary `$share` group; the rule engine has no sinks. |
| [GLOSSARY.md](GLOSSARY.md) | All | MQTT + mqttd clustering/security vocabulary. |
| [REVIEW-PANEL.md](REVIEW-PANEL.md) | Maintainer | Method for external-style documentation review panels. |
| [CAPABILITY-PLAN.md](CAPABILITY-PLAN.md) | Historical | v0.1 mission/principles; live status is the [delivery dashboard](delivery/STATUS.md). |

## By goal

The README's documentation table until 2026-10-25.

| goal | doc |
|---|---|
| Everything, long form | [GUIDE.md](../GUIDE.md) — walkthroughs, Limitations, resizing, upgrades, hot reload |
| Evaluate | [EVALUATION.md](EVALUATION.md) · [COMPARISON.md](COMPARISON.md) · [TEST-EVIDENCE.md](TEST-EVIDENCE.md) |
| Deploy | [SECURED-CLUSTER-TUTORIAL.md](SECURED-CLUSTER-TUTORIAL.md) · [KUBERNETES.md](KUBERNETES.md) |
| Build clients | [CLIENT-GUIDE.md](CLIENT-GUIDE.md) |
| Filter, transform, re-route messages | [RULES.md](RULES.md) · [RULES-COOKBOOK.md](RULES-COOKBOOK.md) |
| Operate | [OPERATIONS.md](OPERATIONS.md) · [ADMIN-CLI.md](ADMIN-CLI.md) · [ADMIN-API.md](ADMIN-API.md) · [SIZING.md](SIZING.md) · [TROUBLESHOOTING.md](TROUBLESHOOTING.md) |
| Audit | [THREAT-MODEL.md](THREAT-MODEL.md) · [HARDENING.md](HARDENING.md) · [compliance/](compliance/) |
| Migrate | [MIGRATION.md](MIGRATION.md) |
| Decisions | [adr/](adr/) · [delivery dashboard](delivery/STATUS.md) |
| Terms | [GLOSSARY.md](GLOSSARY.md) |

## Generated catalogues (not stakeholder primaries)

| Document | Stakeholder | One line |
|---|---|---|
| [test-inventory.md](test-inventory.md) | Contributor / CI | Every test function the binaries contain; `check-test-hygiene.py` holds it. |
| [test-settling-delays.md](test-settling-delays.md) | Contributor / CI | Deliberate wall-clock waits in tests, catalogued by the same gate. |
| [TEST-EVIDENCE.md](TEST-EVIDENCE.md) | Evaluator / auditor | Tests, fuzz targets, benchmarks and CI steps counted from the tree, with what no workflow runs; `gen-test-evidence.py` holds it. |

## Directories

| Path | Stakeholder | One line |
|---|---|---|
| [`adr/`](adr/) | Contributor (internal) | Why a decision was made. Frozen once Accepted. |
| [`delivery/`](delivery/) | Contributor (internal) | How it is built and where each task stands. [STATUS.md](delivery/STATUS.md) is generated. |
| [`benchmarks/`](benchmarks/) | Evaluator / operator | Published numbers with method, limits, and dated caveats. Start at [RIG2-RESULTS.md](benchmarks/RIG2-RESULTS.md): every figure the README states and its method. [EVIDENCE.md](benchmarks/EVIDENCE.md) compares with published cluster benchmarks and says where competitors win. |
| [`compliance/`](compliance/) | Compliance / procurement | ADR 0067 mappings (EU CRA, IEC 62443, SOC 2/ISO 27001, crypto policy, OpenSSF). |
| [`postmortems/`](postmortems/) | Operator / contributor | Incident write-ups. |
| [`review-panels/`](review-panels/) | Maintainer | Dated panel runs. |
| [`examples/`](examples/) | Operator | Ready-made config presets (e.g. bounded-node). |
| [`mqttd.example.toml`](mqttd.example.toml) | Operator | Fully-commented TOML template matching the generated config reference. |

The compliance mappings at [`compliance/`](compliance/) plus [SUPPORT.md](../SUPPORT.md)
are the procurement surface; they are not duplicated here because they already
carry their own version stamps (ADR 0067).
