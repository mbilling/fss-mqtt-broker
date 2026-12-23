# mqttd — a security-first, cluster-native MQTT broker

[![CI](https://img.shields.io/github/actions/workflow/status/mbilling/fss-mqtt-broker/ci.yml?branch=main&label=CI)](https://github.com/mbilling/fss-mqtt-broker/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/mbilling/fss-mqtt-broker)](https://github.com/mbilling/fss-mqtt-broker/releases)
[![License](https://img.shields.io/github/license/mbilling/fss-mqtt-broker)](LICENSE)
[![Container image](https://img.shields.io/badge/ghcr.io-fss--mqtt--broker-blue?logo=docker)](https://github.com/mbilling/fss-mqtt-broker/pkgs/container/fss-mqtt-broker)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/mbilling/fss-mqtt-broker/badge)](https://scorecard.dev/viewer/?uri=github.com/mbilling/fss-mqtt-broker)
[![OpenSSF Best Practices](https://www.bestpractices.dev/projects/14161/badge)](https://www.bestpractices.dev/projects/14161)

An MQTT 3.1.1 and 5.0 broker in Rust that clusters, replicates durable sessions by
default, and ships every feature under Apache-2.0.

> - **Durable QoS 1 scales linearly:** 2,992,500 msg/s with no message lost on 18 nodes,
>   165k a node from 3 nodes to 18, with site bridges feeding one `$share` group; every
>   message is acked after fsync and a quorum copy on another node.
> - **Against HiveMQ:** 390,300 durable msg/s with no message lost on 96 vCPU from
>   thousands of small publishers, at ack p99 112 ms; HiveMQ 4.18 publishes 270,000 on the
>   same 96 vCPU.
> - **On ten 4-vCPU nodes:** 292,200 durable, 876k with clean sessions, 973k at QoS 0.
> - **Every feature, no paid tier:** clustering, durable replication, OIDC, audit, operator.

## Why mqttd

- **Cost per message.** At the same cloud price per vCPU, a durable QoS 1 cluster with 2
  copies costs 1.45–4.2× less to run than HiveMQ 4.18's published run, and HiveMQ's
  licence comes on top. Clustering needs their commercial edition, whose price isn't
  published. Per vCPU, mqttd carries 11,900 msg/s on 4-vCPU nodes against HiveMQ's 2,812;
  on HiveMQ's own shape, 3 × 32 vCPU, it carries 3,816, 1.36× HiveMQ's, because a node's
  throughput is bound by its one hub task. The hardware behind a million msg/s costs
  $2,650 a month on 4-vCPU nodes and $7,757 on 16-vCPU nodes, against $11,213 at
  HiveMQ's published rate. HiveMQ's figure is its own: we haven't
  reproduced it, and its payload isn't published. [The results](docs/benchmarks/RIG2-RESULTS.md)
- **No paid tier.** HiveMQ sells clustering in its commercial edition (the Community
  Edition is single-node), EMQX licenses production clustering under BSL 1.1 since 5.9,
  and VerneMQ's official binaries need a paid licence for commercial production. In
  mqttd, clustering, durable replication, OIDC, the audit chain, the Kubernetes operator
  and the FIPS variant are in the one Apache-2.0 build; the code it compiles in from
  others keeps its own licences ([License](#license)).
  [Licensing](docs/COMPARISON.md#licensing--distribution)
- **Data safety by default.** Durable sessions keep 2 copies (configurable 2–7) without
  any extra configuration, and an acknowledged QoS 1 or 2 message survives the loss of a
  node, proven under SIGKILL and partition harnesses.
  [Limitations](GUIDE.md#limitations) lists the edges.
- **Secure and auditable by default.** TLS 1.3, mTLS or OIDC identity, a deny-by-default
  ACL, revocation that evicts live sessions, and a hash-chained audit log. Every insecure
  mode is opt-in and logged `INSECURE:`. Mappings for EU CRA, IEC 62443 and SOC 2 /
  ISO 27001: [docs/compliance/](docs/compliance/).
- **Operable.** One static binary in a ~14 MB distroless image, a Helm chart, a
  Kubernetes operator, and cosign-signed reproducible builds with SBOM, SLSA provenance
  and VEX. [Install and verify](GUIDE.md#install-and-verify)

mqttd has no production users yet. The evidence below is what it offers instead.

## Evidence

Durable QoS 1 is the hardest path a broker serves: every acknowledgement waits for
fsync and a quorum copy on another node. It is the one we measure first.

![Durable QoS 1 in the plant shape on AWS: one column per cluster at its maximum lossless msg/s from 3 to 18 nodes, coloured by node type, with a dotted line extending the 3-node rate per node; 12 nodes on m6i.4xlarge stop where their network cards throttled, the same 12 nodes on c6in.4xlarge reach the rig's rate ceiling of the time, and 18 nodes on c6in.4xlarge stay on the line](docs/benchmarks/img/rig2/plant-scale-out.svg)

- **Add a node, add 165k msg/s.** The plant shape: every site is one bridge connection
  carrying its own 250 topics, and one durable `$share` historian group takes them all.
  On AWS, with 16-vCPU nodes, 3 × m6i.4xlarge carry 495,800 msg/s, 5 carry 826,300, 8
  carry 1,322,000, 12 × c6in.4xlarge carry 2,000,000, all the rig offered then, and 18 ×
  c6in.4xlarge carry 2,992,500: 165k a node from 3 to 18, no message lost, ack p99 under
  1 s. At ack p99 ≤ 100 ms each cluster carries 66–85% of its maximum, the 18 nodes 75% at
  35 ms.
- **The network card, not the broker.** Twelve m6i.4xlarge nodes stopped at 1,322,000
  msg/s (ack p99 39 ms): from about 110k msg/s a node their network cards exceeded AWS's
  packet allowance, and the ladder ended on a round that one load generator's host
  decided, not the brokers. Twelve c6in.4xlarge nodes, the same CPU behind a
  network-optimized card, moved 1.15 million packets a second each with no exceedance and
  carried 2,000,000.
- **At 18 nodes, the hub task again.** The 18 c6in.4xlarge nodes stopped where their one hub
  task did: the busiest was 85% busy, its broker using 6 of its 16 cores. Their network cards
  came close: at 2,992,500 msg/s the busiest moved about 1.05 million packets a second, and
  5 or 6 of the 18 briefly exceeded their packet allowance in every round.
- **Grown under load.** The 5-, 8- and 12-node m6i.4xlarge clusters were built by joining
  nodes to a cluster carrying traffic (3 → 5, 5 → 8, 8 → 12) and measured after. The first
  two joins kept every session and every message. The 8 → 12 join lost 11 durable
  sessions ([#1218](https://github.com/mbilling/fss-mqtt-broker/issues/1218)). A defect
  that loses sessions this way was found in the code and fixed: a node joining a large
  cluster could treat its own empty copy of some sessions' stored state as complete before
  it had heard of every member. The run kept no broker logs, so whether that is what lost
  these 11 is not shown, and the join has not been measured on the rig since. While
  its last joiner formed, its brokers also refused deliveries, and the publishers sent
  those messages again
  ([#1219](https://github.com/mbilling/fss-mqtt-broker/issues/1219)). That is fixed in
  [#1220](https://github.com/mbilling/fss-mqtt-broker/pull/1220) but not yet measured on
  the rig. No message went missing end to end.

![Ack p99 on a log scale by msg/s per node for every step of the six plant-shape ladders: the 3-, 5- and 8-node m6i.4xlarge ladders and the 12- and 18-node c6in.4xlarge ladders lie on one curve, about 1 ms at low load and 0.4–0.7 s at 165k a node; the 12-node m6i.4xlarge ladder leaves it at 110k a node, its network cards throttled](docs/benchmarks/img/rig2/plant-latency.svg)

The standard durable workload is the other extreme: thousands of publishers at 50 msg/s
each, into `$share` groups of persistent consumers. On Hetzner and AWS, against HiveMQ's
published run:

![Cluster msg/s as columns from 4 to 96 vCPU on a linear vCPU axis, each column labelled with its shape as nodes × vCPU each and what its hardware costs a month per million msg/s, one panel each for durable QoS 1, QoS 1 with clean sessions and QoS 0, with HiveMQ 4.18's published point beside mqttd's at 96 vCPU, measured on the 1.3.0 candidate](docs/benchmarks/img/readme-scale-out.svg)

- **Durable QoS 1** carries 142,800 msg/s on 3 × 4 vCPU (11.9k per vCPU), 292,200 on
  10 × 4 (7.3k) and 390,300 on 6 × 16 vCPU on AWS (4.1k), with no message lost; at ack
  p99 ≤ 1 s, the same 142,800, 228k and the same 390,300. The 3-node figure is the 1.3.0
  release's code; the others were measured before
  [ADR 0092](docs/adr/0092-hub-task-ceiling.md) cut the hub's work per message.
- **HiveMQ's shape,** 3 × 32 vCPU on AWS: 366,300 msg/s with no message lost on the v1.3.0
  release, where HiveMQ 4.18 publishes 270,000. Six 16-vCPU nodes carried 390,300 on the
  same 96 vCPU before ADR 0092 T3 cut the hub's work per message; they are not re-measured
  yet.
- **QoS 1 with clean sessions** carries 271k on 3 × 4 vCPU and 876k on 10 × 4; **QoS 0**
  340k and 973k.
- **One node** carries 92,900 durable on 4 vCPU and 131,900 on 32 (one copy, fsync only):
  a node's throughput is bound by its one hub task far more than by its vCPU.

![What the hardware behind a million msg/s of durable QoS 1 costs a month: mqttd's measured range across node sizes as one bar, HiveMQ 4.18's published run as a dashed bar, both at AWS m6a.8xlarge prices, licence not included](docs/benchmarks/img/readme-durable-cost.svg)

- **What it costs.** Both brokers are priced per vCPU at AWS `m6a.8xlarge` on-demand rates,
  the instance HiveMQ's run used. Hetzner charges about the same per vCPU. Every mqttd
  point is its run's maximum lossless step.
  - **3 nodes:** mqttd's durable cluster costs 4.2× less than HiveMQ at the same traffic.
  - **10 nodes:** it costs 2.6× less, because mqttd's per-node durable rate falls.
  - **At HiveMQ's own vCPU count and price,** 96 vCPU for $3,027 a month: six 16-vCPU
    nodes carry 390,300 msg/s against HiveMQ's published 270,000, 45% more, so 1.45× less
    per message.
  - **HiveMQ's traffic, 270,000 msg/s,** fits on ten 4-vCPU nodes: they carry 292,200 for
    $1,261 a month, 2.4× less than HiveMQ's $3,027. Measured, no line drawn.
  - **Per million msg/s,** the hardware costs $2,650 a month on 3 × 4 vCPU, $4,317 on 10 × 4
    and $7,757 on 6 × 16, against $11,213 at HiveMQ's published rate; the chart above
    prints it under every column.
  - **The licence:** HiveMQ's clustering licence comes on top, at a price not published.

![Durable QoS 1 per vCPU: mqttd on 4-, 16- and 32-vCPU nodes against HiveMQ 4.18's published figure](docs/benchmarks/img/readme-durable-per-vcpu.svg)

**How a step is judged** ([ADR 0090](docs/adr/0090-benchmark-rig-redesign.md)): a run
climbs a ladder of offered rates and bisects to the highest step that holds.
- **Carried:** a step counts only when all 3 of its rounds lose no message and the brokers
  take at least 99% of the offered msg/s.
- **Throughput** comes from the brokers' own counters.
- **Latency** is the p99 on the load generator's own clock, the mean of the rounds. It is
  GREEN at ≤ 1 s, YELLOW at ≤ 5 s and RED above.
- **A floor, marked ≥:** a ladder that ends at the generators' rate ceiling, or on a round
  that one generator's own host decided, has no measured knee; its last carried step is a
  floor.

[RIG2-RESULTS.md](docs/benchmarks/RIG2-RESULTS.md) has every step, how it was measured and
the limits of these runs. Where the others beat us (memory, tail latency at their knee,
connection scale, track record):
[Where competitors win](docs/benchmarks/EVIDENCE.md#where-competitors-win).

## Feature matrix

✅ open build · 💰 **paid edition only** · ⚠️ partial · ✖ absent · n/v not verified.
A subset of the full matrix in [COMPARISON.md](docs/COMPARISON.md) (dated 2026-10-12),
which carries every row, the notes and the sources.

| | mqttd | EMQX 6.x | HiveMQ CE | Mosquitto 2.x | VerneMQ 2.2 |
|---|---|---|---|---|---|
| Clustering | ✅ | 💰 BSL | 💰 | ✖ | ✅ (💰 binaries) |
| Replicated sessions | ✅ default | ⚠️ opt-in | 💰 | n/a | ✖ |
| Acked msg survives node loss | ✅ proven | n/v | 💰 | n/a | ✖ |
| Shared subscriptions | ✅ cluster-wide | ✅ | ✅ node | ✅ node | ⚠️ |
| Rule engine | ✅ EMQX rule SQL, no sinks | ✅ | ✖ | ✖ | ✖ |
| Bridge | ✅ | ✅ | ✖ | ✅ | ✅ |
| JWT client auth | ✅ | ✅ | 💰 | ✖ | ✖ |
| OIDC (JWKS discovery) | ✅ | ⚠️ JWKS URL | 💰 | ✖ | ✖ |
| Revocation reaches live sessions | ✅ | n/v | ✖ | ⚠️ dynsec only | ✖ |
| Tamper-evident audit | ✅ | n/v | n/v | ✖ | ✖ |
| Kubernetes operator | ✅ | ✅ | 💰 | ✖ | ⚠️ unmaintained |
| Signed reproducible builds + SBOM | ✅ | n/v | n/v | ✖ | ✖ |
| **License** | **Apache-2.0** | BSL 1.1 | Apache-2.0 | EPL/EDL | Apache src / EULA bin |

## Get started

**Local, one node** (plaintext and anonymous: a first look, never a deployment):

```sh
docker run -d --name mqttd -p 1883:1883 \
  -e MQTTD_PLAINTEXT_BIND=0.0.0.0:1883 -e MQTTD_ALLOW_ANONYMOUS=1 \
  -e MQTTD_DATA_DIR=/var/lib/mqttd -v mqttd-data:/var/lib/mqttd \
  ghcr.io/mbilling/fss-mqtt-broker:latest

mosquitto_sub -h 127.0.0.1 -p 1883 -t 'sensors/+/temp' &
mosquitto_pub -h 127.0.0.1 -p 1883 -t 'sensors/kitchen/temp' -m '21.5C'
```

**Kubernetes, Helm** (three nodes with TLS, per-node cluster certificates and an ACL;
the charts install from a checkout):

```sh
git clone https://github.com/mbilling/fss-mqtt-broker && cd fss-mqtt-broker
LEAF_DAYS=30 NS=mqttd REPLICAS=3 ./deploy/helm/mqttd/bootstrap.sh
helm install mqttd deploy/helm/mqttd -n mqttd \
  --set replicaCount=3 \
  --set secrets.tls.secretName=mqttd-tls \
  --set secrets.peerTls.secretName=mqttd-peer-tls \
  --set secrets.gossipKey.secretName=mqttd-gossip
```

**Kubernetes, operator** (the same objects from an `MqttdCluster`; render parity with
the chart is CI-gated):

```sh
# CRDs ship in crds/ and are applied on first install.
helm install mqttd-operator deploy/helm/mqttd-operator -n mqttd
# The example names the Secrets deploy/helm/mqttd/bootstrap.sh mints (run it first):
kubectl -n mqttd apply -f deploy/helm/mqttd-operator/example-mqttdcluster.yaml
kubectl -n mqttd get mqc mqttd -w
```

Chart and operator details: [KUBERNETES.md](docs/KUBERNETES.md).

Next: the secured setup, TLS 1.3 + mTLS + ACL and CI-tested, in
[GUIDE.md](GUIDE.md#single-node-secured-tls-13--mtls--acl); Windows in
[GUIDE.md](GUIDE.md#try-it-in-two-minutes); a first rule (filter, reshape, re-route) in
[RULES.md](docs/RULES.md#try-it-in-two-minutes).

## Learn more

| | |
|---|---|
| Evidence | [EVIDENCE.md](docs/benchmarks/EVIDENCE.md) · [docs/benchmarks/](docs/benchmarks/) · [COMPARISON.md](docs/COMPARISON.md) |
| Test evidence | [TEST-EVIDENCE.md](docs/TEST-EVIDENCE.md): 3,400+ tests in the inventory, 3,300+ of them reached by a `cargo test` line of an enabled workflow job; 10 fuzz targets; 29 enabled jobs in 7 workflows. Counted from the tree, not from a run. |
| Hardening | [HARDENING.md](docs/HARDENING.md) · [THREAT-MODEL.md](docs/THREAT-MODEL.md) |
| Observability | [shipped alerting](docs/OPERATIONS.md#shipped-alerting) · [`deploy/observability/`](deploy/observability/) |
| Rule engine | [RULES.md](docs/RULES.md) · [RULES-COOKBOOK.md](docs/RULES-COOKBOOK.md) |
| Admin API and CLI | [ADMIN-API.md](docs/ADMIN-API.md) · [ADMIN-CLI.md](docs/ADMIN-CLI.md) |
| Configuration | [CONFIGURATION.md](docs/CONFIGURATION.md) · [`mqttd.example.toml`](docs/mqttd.example.toml) |
| Migration | [MIGRATION.md](docs/MIGRATION.md): Mosquitto, EMQX and HiveMQ configs and ACLs to a reviewed draft |
| Architecture | [ARCHITECTURE.md](docs/ARCHITECTURE.md) · [`docs/adr/`](docs/adr/) (93 ADRs, per-task status) |
| Roadmap | [ROADMAP.md](docs/ROADMAP.md) · [delivery dashboard](docs/delivery/STATUS.md) |
| Policies | [SECURITY.md](SECURITY.md) · [SUPPORT.md](SUPPORT.md) · [docs/compliance/](docs/compliance/) · [security/vex/](security/vex/) |
| Everything else | [GUIDE.md](GUIDE.md), the long form · [docs/README.md](docs/README.md), the index |

## Support

- **Security reports, privately:** <https://github.com/mbilling/fss-mqtt-broker/security/advisories/new>,
  never a public issue. Policy, scope and timelines: [SECURITY.md](SECURITY.md); per-release
  CVE dispositions: [security/vex/](security/vex/).
- **Everything else:** [GitHub Issues](https://github.com/mbilling/fss-mqtt-broker/issues),
  the only channel today; no chat or forum yet.
- **Lifecycle:** the three most recent minor lines are patched; upgrades go one release
  at a time ([SUPPORT.md](SUPPORT.md)). `v1.3.0` is released and signed.
- **Commercial:** support, SLAs and certified builds, never features. Nothing is
  published yet; open an issue.

## Contributing

[CONTRIBUTING.md](CONTRIBUTING.md) · [Code of Conduct](CODE_OF_CONDUCT.md). Decisions
live in ADRs, progress in delivery docs; a task title is a claim that must be true, and
prose must not actively mislead.

```sh
cargo build && cargo test && cargo clippy --all-targets && cargo deny check
./scripts/interop/run.sh     # foreign-client conformance
mqttui --list                # There are 161 runnable scripts here: demos, smokes, migrations, benches
```

## License

[Apache-2.0](LICENSE): every crate, binary and image. No paid tier, no feature gates.
The third-party code compiled into them keeps its own licences; from 1.4.0 every release
and image carries their texts and notices ([licenses/README.md](licenses/README.md)). For
the FIPS variant, whose AWS-LC module is partly under the OpenSSL and SSLeay licences:

> This product includes software developed by the OpenSSL Project for use in the OpenSSL
> Toolkit. (http://www.openssl.org/)
>
> This product includes cryptographic software written by Eric Young (eay@cryptsoft.com).
>
> This product includes software written by Tim Hudson (tjh@cryptsoft.com).
