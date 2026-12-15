# Operations — day-2 procedures (Kubernetes-first)

**Verified against `v1.0.16` (2026-09-11).** The Helm chart (`deploy/helm/mqttd`, [ADR 0047](adr/0047-kubernetes-deployment.md))
encodes the deployment contracts: StatefulSet with per-pod volumes, decommission-drain
on scale-down, one-at-a-time rolls, a PodDisruptionBudget, and `--check-config` before
serving. This page is the rest: the procedures an operator runs *after* day 1. Signals
and files are the control surface, and configuration is only ever changed through the file
([GUIDE](../GUIDE.md#principles)). The optional, authenticated
[admin API](#the-admin-api-adr-0081) answers questions about the running cluster and runs a
short list of audited actions. It writes no configuration, except the rules file for a
subject listed in `[rules] admin_writers`, which is empty by default ([Rules](#rules-adr-0083)).

## Certificate / ACL / CRL rotation — automatic

The chart sets `[runtime] config_watch_secs = 30`: the broker polls the mounted policy
files (TLS cert/key/client-CA, ACL, CRLs, password/JWT files, and the cluster-bus
CA/cert/key — [ADR 0033](adr/0033-config-file-watch-reload.md))
and reloads through the validate-before-swap path when any changes on disk.

**Procedure:** update the Secret/ConfigMap (or let cert-manager renew it). The kubelet
projects the new content into the mounted volume (allow up to ~a minute of kubelet sync
+ the 30 s poll); the broker reloads, and — per [ADR 0040](adr/0040-revocation-reaches-live-state.md)
— the new policy **sweeps live state** (a CRL'd client's session ends, a removed grant
stops its flow).

**Verify:** `mqttd_security_reloads_total{trigger="watch"}` increments; the reload is
audit-logged. A malformed file is rejected and the running policy kept — fix the file
and the watcher retries on the next poll.

**Check the material before (and after) it lands:** `mqttd --check-tls [--config <path>]`
reads every certificate, key, CA bundle and CRL the config names — `[tls]`,
`[cluster.peer_tls]` and `[admin]` — and prints one `[ ok ]` / `[warn]` / `[FAIL]` line per
check: files load, the key matches its certificate, the chain file is in order (leaf first,
each certificate issued by the next), each certificate's validity window (expired or not yet
valid fails; past the [expiry warning threshold](#certificate-lifetimes-what-the-broker-tells-you-adr-0088)
of its lifetime warns), the leaf's CN and SANs, a non-empty CA bundle, and a CRL that parses
and is neither past its `nextUpdate` nor past that threshold of its window (both warn). It
binds nothing and exits `1` on any failure, so it works as a CI gate, a cron job, or a
`kubectl exec` on the distroless image.

**See what the node actually runs:** `mqttd --print-config [--config <path>]` prints the
effective config — defaults, file and `MQTTD_*` env merged and validated exactly as at
boot — as TOML. Inline secrets (the gossip keys, credentials and query strings in URL
settings) are replaced by `sha256:<16 hex>` fingerprints, the same truncation `/statusz`
uses for key fingerprints, so two nodes can be compared without the secret being printed.

**Trust note (audit #203):** because revocation sweeps live state, *write access to the
mounted CRL file is the power to evict any mTLS client* — an attacker (or a bad
automation) who can modify that file can force-disconnect healthy sessions
cluster-wide, a denial of service through the security machinery doing its job.
Protect the policy volume (Secret RBAC, no wide ConfigMap write grants) to the same
standard as the credentials it revokes; the audit log records each reload with its
trigger, which is the forensic trail if it happens.

## Certificate lifetimes: what the broker tells you (ADR 0088)

The broker issues no certificates and renews none. The lifetime is chosen where the
certificate is minted, and **rotating in due time is the operator's duty**, whether the
operator is cert-manager or a person ([ADR 0088](adr/0088-credential-lifetimes-and-rotation.md)).
The broker's part is that you are not surprised: for every certificate file, CA bundle and
revocation list it has loaded, it exports how long is left, warns in its log, and the chart
ships the alert.

**The gauges.** One series per loaded file, labelled by a fixed `role` and nothing else
(never a path, a subject or a serial):

| `role` | File | Loaded when |
|---|---|---|
| `listener` | `tls.cert` | a TLS, WSS or QUIC listener is bound |
| `client_ca` | `tls.client_ca` | as `listener`, and set |
| `client_crl` | `tls.crl` | a TLS or WSS listener is bound, and set |
| `peer` | `cluster.peer_tls.cert`, this node's own cluster certificate | the cluster bus has its CA, certificate and key |
| `peer_ca` | `cluster.peer_tls.ca`, the cluster CA | as `peer` |
| `peer_crl` | `cluster.peer_tls.crl` | as `peer`, and set |
| `admin` | `admin.cert` | `admin.bind` is set |
| `admin_ca` | `admin.client_ca` | `admin.bind` is set |

- `mqttd_tls_expiry_seconds{role}`: seconds until expiry. It counts down, reads `0` in the
  last valid second and is **negative once expired**, by how long.
- `mqttd_tls_lifetime_spent_ratio{role}`: the fraction of the validity window that is
  spent. `0` when new (and before `notBefore`), `1` at expiry, above `1` after it. This is
  the one to alert on: `>= 0.667` means the same for a certificate that lives a day and a
  CA that lives ten years.
- `mqttd_tls_expiry_warn_ratio`: the fraction this node warns at, from
  `tls.expiry_warn_permille` (below), so a rule can compare against the node's own setting.

What a series is about:

- **A certificate file** (`listener`, `peer`, `admin`) is reported by the certificate in it
  that **expires first**. That is normally the leaf. If the file carries an intermediate
  that runs out before the leaf, the series is the intermediate's: both numbers come from
  that one certificate, and the log line and `--check-tls` name it.
- **A CA bundle** is reported by its earliest-expiring CA. During a CA change the bundle
  holds the old and the new CA and the series is the old one's until you remove it.
- **A revocation list** is reported by its `nextUpdate`, over its `thisUpdate..nextUpdate`
  window. A list that states no `nextUpdate` has no window and **no series**.
- A file whose expiry cannot be read (it was replaced by something unparseable between
  the reload and the read) has no series until the next reload, and a warning says so.
- **Material that is not valid yet** (a certificate dated ahead, a clock that is behind)
  reads as new on the gauges: `0` spent. Peers refuse it all the same, so the log warns
  about it (`is not valid yet: its validity begins in …`) and `--check-tls` fails it.

The numbers are computed when `/metrics` is scraped (or OTLP exports), from the validity
window read at load, so they move between scrapes. They follow a reload: when the watcher
or `SIGHUP` swaps a renewed certificate in, the series is the new certificate's from that
moment. A rejected reload leaves the old material in force and its series unchanged. The
windows are read from the files just after the reload built its TLS contexts from them; a
file replaced in between is described a tick early, and the watcher's next reload loads
it. One exception: the QUIC listener serves the certificate it loaded at startup (ADR 0036), so on
a node whose only client-facing TLS is QUIC the `listener` and `client_ca` series stay
those of startup until a restart.

**The log.** Once the threshold fraction of a lifetime is spent the node logs a `WARN`
naming the role, the setting, the file, the certificate, the fraction spent and the time
left; once it has expired, an `ERROR`:

```
WARN mqttd::tls_expiry: TLS material: leaf CN=mqttd-0 has spent 71.3% of its lifetime (warning threshold 66.7%): it expires in 6h 53m, on Oct 14 13:12:55 2026 +00:00 — rotate it in time (ADR 0088) role="peer" setting="cluster.peer_tls.cert" path=/etc/mqttd/cluster/mqttd-0.crt
ERROR mqttd::tls_expiry: TLS material: leaf CN=mqttd-0 EXPIRED 2m 10s ago, on Oct 14 13:12:55 2026 +00:00 — replace it now (ADR 0088) role="peer" setting="cluster.peer_tls.cert" path=/etc/mqttd/cluster/mqttd-0.crt
```

Each is written when the node first sees it (at startup, after the reload that loaded the
file, or within a minute of the threshold or the expiry being crossed) and then **at most
once an hour per role** while it stays so. A reload that leaves a file as it was does not
repeat its warning. A healthy certificate is never mentioned.

**The threshold** is `tls.expiry_warn_permille` (`MQTTD_TLS_EXPIRY_WARN_PERMILLE`), in
thousandths of the lifetime: `1..=1000`, default `667`, two thirds. It applies to every
role, the cluster bus's and the admin listener's included, and is read at startup like the
rest of `[tls]`. Renewal should be scheduled before it. **cert-manager's default is not
early enough:** without `renewBefore` it renews at exactly two thirds of `duration`, which
is the default threshold, so every routine renewal of a short-lived certificate can log
one warning while the new Secret travels to the pod. Set `renewBefore` above a third of
`duration` (for a 24-hour certificate, `10h` rather than the default `8h`) and a healthy
cluster is silent. The alert waits five minutes for the same reason; the log does not. `mqttd --check-tls` and
`mqttd --check-config` judge against the same value and print it; `--check-config` adds a
`warning:` line for each file on the host that is past it, expired or not valid yet, and
its exit status is unchanged (the configuration is valid).

**The alerts** (chart `PrometheusRule`, [runbook](#alert-tls-material-nearing-expiry)):
`MqttdTlsExpiryWarning` when a series has been past the node's threshold for five minutes,
`MqttdTlsExpiryImminent`
(page) when less than a tenth of the lifetime and less than 30 days are left, or it has
expired. A deployment without alerting takes the risk of a missed rotation knowingly.

**What a ten-year CA does with a fraction.** It warns from two thirds of its life, which
is years. That is the fraction doing what it says, and a CA change is the one rotation
that is not hot (below), so the warning is not wrong; if it is too early for you, route
`role=~".*_ca"` to a quieter receiver. The page waits for the last 30 days.

**What happens when a node's cluster certificate expires** (ADR 0088 D3, D4). The node is
out of the cluster, at once and with no grace period and no setting that keeps it in:

- **Gossip is dropped, per datagram.** Every datagram is checked against its sender's
  certificate, so the node's gossip is refused by each peer from the moment of expiry
  (`mqttd_gossip_rejected_total{reason="expired"}`), and the peers' failure detectors
  declare it dead.
- **Its established peer links end** within a second of `notAfter` (the hub looks every
  second; the bound D3 sets is a minute). Each side of a link records, at the handshake,
  when the peer's certificate and its own end, and ends the link at the earlier of the
  two: `WARN peer link ended: a certificate it was admitted under has expired` and
  `mqttd_revocation_evictions_total{reason="peer-cert-expired"}` on the side whose peer
  ran out, `reason="own-cert-expired"` on the side whose own certificate did. It is ended
  as a lost link, not as a departure: what the peer announced and what its subscribers
  are owed are kept, as for any link that drops (ADR 0087), until the failure detector's
  verdict and the hold that follows it run their course.
- **No new link forms**, in either direction. The TLS handshake refuses an expired
  certificate, the cluster bus never resumes a TLS session (a resumed handshake would
  not look at the certificate again), and admission checks both ends of the link once
  more: `WARN peer link refused: a cluster-bus certificate has expired`, at most once a
  minute.

A certificate dated up to **60 seconds ahead** of a node's clock is accepted, on the link
and in gossip (O3), so a renewed node whose clock runs a little fast is not refused;
there is no allowance at the other end. **A renewal moves the links made before it, one
at a time, before the old certificate ends.** A TLS session keeps the certificates of its
handshake, so a link made with the old certificate cannot outlive it. The node that dials
the link makes a new one alongside it on the renewed certificates, the new one takes over,
and the old one is closed a few seconds later, once what was in flight on it has arrived.
The peer is linked throughout: no link is lost, nothing is held for it, and its `$share`
members stay reachable. `INFO moving a peer link to renewed certificates
(make-before-break)` on the dialing side, then `peer link established` on both.

- **When:** after the dialing node's own reload commits a renewed certificate, at a random
  moment within half the time left (at most five minutes), so a node's links move one at
  a time and nodes minted together do not all move in the same second. A link whose peer
  renewed, or whose first try came before the peer had, moves in a window of a quarter of
  its life (at most five minutes) that closes a minute before the end (an eighth of the
  life for short ones), and is tried again every tenth of that window until the end.
- **A try that gets nothing later** (neither side renewed yet) closes its connection
  before the peer handshake; the peer sees only a TLS connection that ended.
- **The end stays strict:** a link that could not be moved still ends at the old
  certificate's end, as above.

**Relayed sessions reconnect once per renewal.** A persistent session that lands on a
node other than its owner is relayed to the owner over the cluster bus (ADR 0005), on a
connection made with both nodes' cluster certificates. That relay stream is held to them
as a link is, on both nodes and with no setting: it ends within a second of the earlier
`notAfter` (`WARN relay stream ended: a certificate it was admitted under has expired`,
`mqttd_revocation_evictions_total{reason="relay-peer-cert-expired"}` or
`reason="relay-own-cert-expired"`), and a reload whose cluster CRL revokes the other
node's certificate ends it at once (`reason="relay-peer-revoked"`). A relay stream cannot
move under a live client, so ending it disconnects the client (v5: DISCONNECT `0x9C`); it
reconnects, is relayed again on the certificates the nodes hold then, and its Will is
published, as on any broker-initiated close. So **a renewal costs each relayed client one
reconnect**, spread rather than all in the old certificate's last second:

- after a node's reload commits a renewed certificate, the streams its old certificate
  holds the end of are ended at random moments over the next few minutes (at most five);
- a stream whose two certificates end together (nodes minted together), or whose other
  node renewed, is ended at a random moment of a five-minute window that closes a minute
  before the end, if it was made at least twenty minutes before that end;
- `INFO relay streams ended ahead of their certificate's end, so their clients reconnect
  on renewed certificates` says how many, per second that ends any. These are not counted
  as evictions.

Clients with a Will that matters, or that reconnect slowly, see this once per rotation; a
daily rotation (O5) means once a day. Clients connected to their session's owner are not
relayed and are not affected.

**Client certificates** are checked at the handshake, and a session that outlives its
certificate is left alone unless `tls.end_sessions_at_cert_expiry`
(`MQTTD_TLS_END_SESSIONS_AT_CERT_EXPIRY`) is on: then the session is ended within a second
of its certificate's `notAfter`, as a revoked one is (v5 clients get DISCONNECT `0x87`),
counted as `mqttd_revocation_evictions_total{reason="cert-expired"}`. Off by default
because devices with long sessions and short certificates exist (O2). A session relayed
to another node (ADR 0005) is not covered: the node serving it does not hold the client's
TLS session. (The relay stream itself is held to the cluster certificates, above.)

A revocation list past its `nextUpdate` still loads and is enforced as it is; revocations
published since are not in it. The gauges, the warning and the alerts report; expiry
itself is what ends things.

## The lifetime is stated; renewing and revoking are commands (ADR 0088)

How long a node's certificate lives is decided when the cluster is deployed, by whoever
deploys it, and whoever operates the cluster renews before that ends. The broker issues
nothing and has no setting for it; it reads the lifetime from the certificate. No path
this repository ships has a default any more:

| Path | Where the lifetime is stated | Without it | Renewal |
|---|---|---|---|
| systemd, bare metal (`deploy/systemd/gen-certs.sh`) | `--lifetime <N>h\|<N>d` on `node` and `renew` (`LEAF_LIFETIME`) | refuses, exit 2, nothing written | `gen-certs.sh renew`, a person or a timer |
| Chart, starter PKI (`deploy/helm/mqttd/bootstrap.sh`) | `LEAF_DAYS=<days>` | refuses, exit 2, nothing written (a run that mints nothing needs none) | delete the leaf files, re-run |
| Chart, cert-manager (`secrets.peerTls.certManager`) | `duration` and `renewBefore` | `helm` refuses to render | cert-manager's csi-driver, in place |
| Operator (`spec.secrets.peerTlsCertManager`) | `duration` and `renewBefore`, required by the CRD | the API server rejects the object | cert-manager's csi-driver, in place |

The compose packaging's one-shot (`deploy/compose/init.sh`, `CERT_DAYS`) is not in this
table: it still mints with a default, for a cluster that lives on one host.

Both scripts print, for what they minted, when it ends and the date to **renew by**: two
thirds of the lifetime, which is the default of `tls.expiry_warn_permille` and so the
moment the broker starts warning about the file (above). Set `RENEW_AT_PERMILLE` for the
script if you changed the broker's threshold. The chart and the operator pass `duration`
and `renewBefore` to cert-manager's csi-driver as `csi.cert-manager.io/duration` and
`csi.cert-manager.io/renew-before`; set `renewBefore` above a third of `duration`, for the
reason given above.

**Short is the aim: hours to a day.** A certificate is good until it ends whether or not
the node it names is still yours, and a short lifetime is what bounds that without anyone
acting. It is also a renewal owed that often. Automate the renewal before choosing hours,
and alert on the expiry gauges: expiry is strict, there is no grace period, and a missed
renewal is a node (or a cluster) that is out until it is renewed.

**Renewing** (systemd; on the admin machine that holds the CA key):

```sh
./gen-certs.sh renew --lifetime 24h mqttd-1     # same CN, same SANs, new keys
# install the four leaf files it names over the old ones on mqttd-1, then:
sudo systemctl reload mqttd                     # or the file watcher, if it is on
mqttd --check-tls                               # the new window, as the broker reads it
```

The node serves the new certificate on its next handshake and signs its next gossip
datagram with the new key, without a restart. A node on its new certificate and one on its
old accept each other, so renew one node at a time, in any order. A peer link made before
the renewal moves to the new certificates before the old one ends, without a link loss
(above). A node that was down past the end of its certificate is
renewed the same way and stays out until the files are on it.

### Removing a node for good

1. **Drain it:** `mqttd --decommission` on the node (the chart's `preStop` runs it on a
   scale-down). It hands the node's data to the others and stops the broker.
2. **Update the others' seed lists** if they name it ([below](#seed-lists-automatic-on-kubernetes-yours-everywhere-else)).
3. **Revoke its certificate.** The drain does not end the node's credentials: its
   certificate is valid until it expires, and whoever holds its key can open a peer link
   with it. `mqttd --decommission` prints this step when the drain completes.

   ```sh
   ./gen-certs.sh revoke mqttd-3      # on the admin machine; writes mqttd-pki/ca/peer-crl.pem
   ```

   Every certificate the CA issued to that node id goes on the cluster's revocation list.
   Put the list on every **remaining** node as the file `cluster.peer_tls.crl`
   (`MQTTD_PEER_TLS_CRL`) names and reload (`systemctl reload mqttd`, or the watcher). Each
   node then ends the revoked node's established links, refuses its handshakes and drops
   its gossip (`mqttd_gossip_rejected_total{reason="revoked"}`), without a restart.

**Have the list configured before you need it.** `cluster.peer_tls.crl` is read at startup;
only the file behind it is reloaded. A cluster deployed without it needs the setting and
one rolling restart before its first revocation takes effect. `gen-certs.sh crl` issues the
empty list to deploy with, and re-issues the current one with a fresh `nextUpdate` (30 days
unless `--crl-lifetime` says otherwise; `mqttd_tls_expiry_seconds{role="peer_crl"}` and the
script's own re-issue-by date tell you when).

Revocation is also the only way to put a node out *before* its certificate ends: a lost
host, a key that may have leaked. With lifetimes of hours it matters less, and it remains
the last step.

**On Kubernetes** nothing in this repository revokes a departed pod's certificate.
cert-manager does not publish revocation lists, and the starter `bootstrap.sh` PKI has no
revoke command. A scaled-down pod's certificate is bounded by its lifetime, which is the
reason to state a short one there; a list from your own CA can be mounted and named with
`MQTTD_PEER_TLS_CRL` through `extraEnv` and `extraVolumes`.

`scripts/deploy-smoke.sh` runs the refusal, a renewal and a revocation against two running
nodes on every CI run.

## Cluster-bus certificates — one per node, and why that is not negotiable

The inter-node bus (`secrets.peerTls`) is **mutually authenticated per node**, so its
Secret holds `ca.crt` plus **one leaf per pod**, keyed by pod name (`<pod>.crt` /
`<pod>.key`). The chart hands each pod its own by path
(`MQTTD_PEER_TLS_CERT=/etc/mqttd/cluster/$(POD_NAME).crt`), which is what makes a per-pod
identity possible at all: a StatefulSet pod template cannot select a different Secret per
ordinal, but every pod can select a different *key* inside one Secret.

A single shared certificate cannot work, however it is minted (issue #262). Four rules,
three of which fail at runtime rather than at issue time:

1. **CN == node id == pod name.** A peer may only claim the id its certificate attests to
   ([ADR 0004](adr/0004-identity-and-authentication.md)); a mismatch logs `peer Hello node
   id does not match its certificate Common Name` and drops the link.
2. **A SAN covering that pod's advertise host** —
   `<pod>.<release>-mqttd-headless.<ns>.svc.cluster.local`. That is the name a dialing peer
   verifies, and rustls checks SANs only: rule 1 satisfies nothing here.
3. **Both `serverAuth` and `clientAuth` EKUs** — every node dials and is dialed.
4. **An ECDSA P-256/P-384 or Ed25519 PKCS#8 key, never RSA.** The same key is the per-node
   gossip signing key ([ADR 0022](adr/0022-signed-gossip.md)), which accepts nothing else.

`deploy/helm/mqttd/bootstrap.sh` mints all of this and **verifies every property it
prints** before installing anything; the CA private key stays on your workstation and never
enters the cluster. For production, cert-manager's csi-driver is the better path — it is the
only option that also keeps each pod to its own key, and the chart renders it: set
`secrets.peerTls.certManager.issuerName` with `duration` and `renewBefore` (both required;
the operator's `spec.secrets.peerTlsCertManager` is the same three fields). The chart
mounts the csi volume, derives `MQTTD_PEER_TLS_*` from its layout
(`tls.crt`/`tls.key`/`ca.crt`) and sets the attributes that satisfy the bus's rules:
`common-name: "${POD_NAME}"`, the pod's headless DNS name, `key-algorithm: ECDSA`,
`key-encoding: PKCS8`, `key-usages: "server auth,client auth"`. A hand-written csi volume
through `extraVolumes` with `secrets.peerTls.dir` still works; then `duration` and
`renew-before` are yours to write.

**Symptoms.** Pods running but never Ready, with `does not match its certificate Common
Name` in the logs → a leaf's CN is not its pod name. A startup failure naming the *gossip
signing key* → the key is RSA. `INSECURE: starting PLAINTEXT peer listener` while a
peerTls Secret is set → the paths are not reaching the broker (the chart derives them; a
hand-rolled `extraEnv` override may be shadowing them). A pod stuck in `Init:Error` whose
init container says `no cluster-bus certificate for <pod>` → see Scaling, below.

**Rotation is hot** (issue #269): the peer-bus CA/cert/key are in the broker's file-watch
scope, and the per-node gossip signing identity — the same key file — is rebuilt in the
same validate-before-swap reload. Replace the files (or let cert-manager renew them) and,
within a watch tick, the rotated leaf is served on the next peer handshake **and** signs
(and is embedded in) the next outgoing gossip datagram. Mid-rotation is safe one node at a
time: verification is per-datagram against the CA, so an already-rotated node and a
not-yet-rotated one accept each other's gossip. `SIGHUP` triggers the same reload where the
watcher is off; a rolling restart still works and remains the recovery path if a node's
mounted material is wrong. Revocation is hot too: a revoked peer's established link is torn
down when the cluster CRL (`MQTTD_PEER_TLS_CRL`) lands. Note the *shared gossip HMAC key*
(`swim.key_file`) is a different procedure — see the next section; and rotating the **CA
itself** is not hot (the gossip verifier pins the startup CA): plan a rolling restart for a
CA change.

## SWIM gossip key rotation — three config rolls (manual by design)

The broker supports a dual-key window (`[cluster.swim] key_accept`,
[config reference](mqttd.example.toml)): datagrams are *sealed* with `key_file` and
*accepted* under `key_file` ∪ `key_accept`. The gossip key is not in the file-watch
reload scope — each phase is a config change that rolls the pods (one at a time,
drain-safe):

1. **Widen acceptance.** Keep sealing with the old key, start accepting the new one:
   `key_file` → old key, `key_accept = ["<new-hex>"]`. Update the Secret + config,
   `helm upgrade`; wait for the roll to complete.
2. **Flip the sealer.** `key_file = new`, `key_accept = [old]`. `helm upgrade`; roll.
   Every node now seals with the new key; laggards' old-key datagrams still accepted.
3. **Close the window.** Remove `key_accept`. `helm upgrade`; roll.

Never skip phase 2: jumping old→new directly partitions the gossip plane mid-roll
(half the fleet rejects the other half's datagrams).

**Verify each phase** (ADR 0054 T3): `mqttd_swim_keys_accepted` reads 2 on every node
while the window is open and must return to 1 after phase 3 — alert if it stays at 2
longer than a rotation should take. `curl <pod>:8080/statusz | jq .keys` shows the
accepted-key *fingerprints* (never material), so you can confirm every node staged the
same new key before flipping the sealer. Config convergence after each roll:
`jq .config.checksum` identical across pods (`mqttd_config_info{checksum}` is the
alertable equivalent).

## Scaling

- **Up — mint the new nodes' certificates FIRST if the cluster bus is on.** A new ordinal is
  a new node id and a new DNS name, so it needs its own leaf (see *Cluster-bus certificates*
  above). Run `LEAF_DAYS=<days> REPLICAS=<n> ./deploy/helm/mqttd/bootstrap.sh` before raising the count
  (the lifetime of the new leaves is stated, there is no default): it
  re-verifies and keeps the existing CA, leaves and gossip key, mints only the new ordinals,
  and re-applies the Secret. A pod whose ordinal has no leaf fails its **init container**
  with a message naming that command, so the rollout stalls visibly at that ordinal instead
  of crash-looping obscurely — and, with `OrderedReady`, no higher ordinal is created.
- **Up:** `kubectl scale sts <name> --replicas=N` or `helm upgrade --set replicaCount=N`.
  New pods seed to the first two stable ordinals and back-fill behind the caught-up
  watermark ([ADR 0043](adr/0043-elastic-cluster-resize.md)). Note `helm upgrade`
  re-renders the config (the joiner readiness floor is a majority of the new count) and
  therefore rolls the fleet; `kubectl scale` grows without a roll but leaves existing
  pods' floor at the old majority until the next upgrade.
- **Down: one step at a time.** Each termination runs the full decommission drain
  (`preStop` → SIGUSR1): the departing node hands every held key to the surviving
  replica set and verifies before exiting. Watch `/readyz` and the drain logs; then
  take the next step. Never drop below a durable quorum
  (`lease_voters`, default 5 → keep ≥ 3 running). The drain does not end the departed
  pod's certificate: see [Removing a node for good](#removing-a-node-for-good).
- **Down and the write floor:** a *consented* decommission shrinks the quorum-committed
  durable roster, so the derived `durable.min_replicas` floor follows it down by itself —
  the common 3→2 and 5→3 shrinks need no action, and neither does 3→1 once the drain has
  committed the 1-member roster. Two cases still need explicit consent, and for both the
  knob is the same one:
  - a shrink to a **single** member while the node still declares
    `ready_min_members >= 2` — `declared` is a lower bound on the witness, so the floor
    stays at 2;
  - an **unconsented** loss with no drain behind it: two of three nodes gone for good, an
    AZ loss, or a DR restore of one node's `data_dir`. Here the committed roster still
    names three members and arms the floor **by itself**, so lowering
    `ready_min_members` changes nothing.

  In both cases the remedy is `durable.min_replicas = 1` on the surviving node. It is a
  `[durable]` edit and `durable` is restart-scoped, so a SIGHUP reload does **not** apply
  it (it logs a requires-RESTART warning with `sections=durable` and keeps the running
  value) — restart the node. Setting it means accepting single-copy durable acks, and the
  broker logs a warning saying so on every start while `ready_min_members >= 2`. Full
  symptom-to-remedy path: [TROUBLESHOOTING](TROUBLESHOOTING.md).
- **PVCs:** the chart ships `persistence.retentionPolicy.whenScaled: Retain` (since
  issue #97), so a scale-down leaves the departed pod's PVC behind **deliberately** —
  see "That orphan is deliberate" below for why (`Delete` applied uniformly erases
  everything at `--replicas=0`), and for when flipping it to `Delete` is reasonable.
  If you keep `Retain`, delete the orphaned PVC by hand once the scale-down is
  permanent — **before** any later scale-up re-creates the ordinal, so the new pod
  starts clean instead of over the drained node's stale data dir.
  Deleting the whole release keeps PVCs (`whenDeleted: Retain`).

## Split-brain detection (ADR 0054 T2)

Every node carries a **cluster identity**: the founder mints it at first bootstrap
(persisted as `cluster-id` in the data dir), joiners adopt it over gossip, and gossip
from a *different* identity is dropped and counted — a second, separately-founded
cluster is **contained**, not merged.

**The check:** `curl <pod>:8080/statusz | jq .cluster_id` across all pods — a healthy
cluster reports exactly one value. Alertable equivalents:
`mqttd_cluster_info{cluster_id}` (two distinct label values across the fleet =
split brain), `mqttd_foundings_total` (any increment after a brand-new cluster's
first boot = something founded again), and
`mqttd_gossip_rejected_total{reason="cluster-mismatch"}` (> 0 = a foreign cluster's
gossip is arriving — find the re-founded node and fence it).

**Recovery:** the node holding the *minority/new* identity is the wrong one. Stop it,
wipe its data dir (including `cluster-id`), and rejoin it with seeds — it adopts the
surviving cluster's identity and back-fills per ADR 0043.

**The odd one out takes itself out of rotation.** A node that is **alone** in its
membership view and is **hearing another cluster's gossip** is the divergent side of a
split brain — it rejects every foreign datagram, so it never learns a peer, while the
healthy majority has each other. It reports `NotReady` rather than serve clients an empty
session and retained store, and says why, so this is not mistaken for a slow start:

```
curl -s <pod>:8080/statusz | jq .quarantine
{ "active": true, "reason": "refounded-beside-live-cluster" }
```

Alert on `mqttd_refound_quarantine == 1`: unlike an ordinary NotReady pod, this one
never recovers on its own. Two consequences to expect while it sits there — under
`podManagementPolicy: OrderedReady` a NotReady pod-0 blocks replacement of higher
ordinals, and it counts against the PodDisruptionBudget, so node drains stall. Both are
the incident being loud, not a second fault. Clear it with the recovery above.

A genuine first bootstrap is alone too, but hears no foreign gossip, so the guard cannot
misfire there. The verdict is live, not latched: a node that rejoins properly serves
again on its own. To
re-bootstrap deliberately beside a cluster you are abandoning, set
`MQTTD_REFOUND_GUARD=false` (env, so it needs no config edit or roll) or
`[cluster] refound_guard = false`.

## Volumes outlive pods (and why scaling to zero is not a restart)

Both PVC retention policies default to **Retain** (issue #97), so a scale-down leaves the
departed pod's volume behind:

```
kubectl -n <ns> get pvc            # data-<sts>-3 is still Bound after shrinking to 3
kubectl -n <ns> delete pvc data-<sts>-3   # reclaim it once you are satisfied
```

That orphan is deliberate. `whenScaled: Delete` is a reasonable setting *while a survivor
remains* — an ordinary shrink drains first (ADR 0043), so the departing volume holds only
superseded state. But Kubernetes applies the policy uniformly, and at `--replicas=0`
there is no survivor to drain to: the same setting erases the only copy of every session,
every retained message, and the cluster identity. Silently, from an operation that looks
like an ordinary restart. Set `persistence.retentionPolicy.whenScaled: Delete` only if
you shrink often, never scale to zero, and would rather not reclaim by hand.

**To restart a whole cluster, do not scale to zero.** Use a rolling restart, which is
quorum-safe and keeps volumes and identity:

```
kubectl -n <ns> rollout restart statefulset/<sts>
```

A full-fleet restart *does* recover on its own (verified: pods return, identity and lease
group intact, all Ready in ~15 s) — the danger was never the restart, it was the volume
deletion that `--replicas=0` used to trigger.

**Reusing an ordinal after a shrink.** With Retain, scaling back up reattaches the old
volume rather than starting empty. That is usually what you want (the node rejoins with
its state and back-fills). If you intend the ordinal to come back *fresh*, delete its PVC
before scaling up.

## Seed lists: automatic on Kubernetes, yours everywhere else

On Kubernetes the chart and the operator derive each joiner's seeds from stable ordinals
(pod-0, pod-1), which is safe because a StatefulSet keeps ordinals stable and removes the
**highest** first on scale-down — so a seed target cannot be decommissioned out from under
a joiner, and a joiner retries its seeds every protocol period until one answers.

Anywhere else — bare metal, compose, systemd — `MQTTD_SWIM_SEEDS` is **yours to maintain**.
If you decommission a node that other nodes name as a seed, update their seed lists;
nothing rewrites them at runtime. A joiner whose every seed is gone will retry forever
without joining.

## The founder rule (read before touching pod-0's storage)

Pod-0 renders with **no seeds**: a pod-0 that starts with an *empty data dir and no
seeds* founds a **new** lease group. With its PV intact this never happens (it knows it
is initialized and rejoins). But **never delete pod-0's PVC while a cluster is live** —
a fresh, seedless pod-0 would found a second cluster beside the survivors (split brain).

If pod-0's volume is lost, the broker contains the damage itself: the re-founded pod-0
is alone and hears the surviving cluster, so it self-quarantines (above) within about a
second of its gossip socket binding — before it could pass readiness — and never enters
the client Service. This holds across restarts, including the operator's fence deleting
and recreating it. Recovery is then the
ordinary replace motion — wipe its data dir and give it seeds so it JOINS
([ADR 0043](adr/0043-elastic-cluster-resize.md)) and back-fills from the survivors.

> **Note (2026-08-06):** an earlier version of this runbook said to give ordinal 0 seeds
> with `helm upgrade --set-string` overriding `config`. That could not work: the
> ordinal-0 "no seeds" decision lives in the **init-container script**, not in the
> `config` blob, so overriding `config` cannot reach it. Rendering a pod-0 that joins
> instead of founding is tracked as ADR 0055 T9; until it lands, recovery is the
> self-quarantine above plus the manual wipe-and-rejoin.

## Which release's default limits a cluster runs (ADR 0041 0041-T21a)

From 1.4.0, some limits default differently on a **new install** than on one upgraded from
1.3.0, so an upgrade never tightens a running deployment. "New" is decided once per
cluster, by the founder, when it mints the cluster id: a founder starting on an empty data
directory mints an id ending in `-1.4` (for example `3f…c1-1.4`). Every other id, including
every id 1.3.0 minted, means the 1.3 defaults. Joiners take their cluster's answer by
adopting its id, so a pod added later runs what its peers run. An existing id is never
rewritten: a cluster founded by 1.3.0 keeps the 1.3 defaults after every node is upgraded,
and a 1.4-founded cluster rolled back to 1.3.0 keeps its id (1.3.0 treats it as opaque).

A founder records 1.3 instead when its data directory already holds a node-id stamp or a
store file, when it has no data directory, or when it is restoring a backup of a 1.3
cluster (it follows the backup's cluster id).

**The check:** `curl <pod>:8080/statusz | jq '{limits_defaults, limits_defaults_from, limits_defaults_cluster}'`.

| Field | Values | Meaning |
|---|---|---|
| `limits_defaults` | `1.3`, `1.4`, `pending` | The column this node applies. `pending`: a joiner that has not yet learned its cluster id; it applies the tighter value of each limit until it does. |
| `limits_defaults_from` | `setting`, `cluster` | Where the column came from; absent while pending. |
| `limits_defaults_cluster` | `1.3`, `1.4` | What the cluster id records; absent while the node knows no id. Differs from `limits_defaults` under a setting, and for up to a second while a joiner that has just learned the id is still `pending`. |

In 1.4.0 the two columns hold the same values; the stages of ADR 0041 0041-T21 that follow
give the 1.4 column its own disk, memory and backlog defaults.

**The override:** `MQTTD_LIMITS_DEFAULTS=1.3` or `1.4` (`[limits] defaults` in TOML)
makes the node apply that column whatever its cluster id records, and a warning says when
the two differ (at startup, or when a joiner learns its id). On a founder minting a new id it also decides what the id
records, **for the whole cluster and for good**. Prefer the environment variable to the
TOML key: 1.3.0 refuses a config file with a key it does not know, so a rollback with the
key in the file would not start.

**A node that stays `pending`:** a node with seeds but no gossip plane
(`cluster.swim.bind` unset) never learns its cluster id. It warns after a minute; set
`MQTTD_LIMITS_DEFAULTS` on it. A node with static peers and no seeds founds its own id and
decides from its own data directory.

**A restore refused over `cluster-id`:** a restore founds a new cluster id, recording the
backup's column (or `MQTTD_LIMITS_DEFAULTS`, when set). If the target data directory still
holds a `cluster-id` from an earlier life or an earlier attempt, the restore keeps it, and if
that id records the other column the node refuses to start and names the file. Delete the
file, or set `MQTTD_LIMITS_DEFAULTS` to the column the file records to keep it.

## Rolling upgrades

**Outside Kubernetes**, `scripts/roll-upgrade.sh` does the same motion for systemd hosts
(over ssh), the Compose reference deployment, or any environment through your own upgrade
and readiness commands. It refuses a target outside the adjacent-release rule below and a
cluster that is not ready, then upgrades one node at a time. After each node it waits until
every node is ready, counts the whole cluster where `/readyz` is readable, and stays ready
for a settle window. It stops at the first node that does not come back. Run it with
`--dry-run` first; `scripts/roll-upgrade.sh --help` lists every option.

```sh
scripts/roll-upgrade.sh systemd --binary ./mqttd node1 node2 node3
scripts/roll-upgrade.sh compose --image ghcr.io/mbilling/fss-mqtt-broker:X.Y.Z --dir deploy/compose mqttd-1 mqttd-2 mqttd-3
```

`helm upgrade` with a new image tag rolls one pod at a time (OrderedReady +
RollingUpdate + PDB `maxUnavailable: 1`); each pod drains via `preStop` before its
restart and rejoins behind the caught-up watermark. Version-skew rules are
[ADR 0039](adr/0039-versioning-and-upgrade-policy.md), in force since v1.0.0:
**adjacent releases only** (a cluster may mix release N and N+1 — the state every
rolling upgrade passes through, and the only mixed state supported and tested);
the peer handshake fails anything wider closed at `Hello`. A roll still pays
the decommission drain on every pod (the `preStop` hook cannot tell a roll from a
shrink — the recorded operator-shaped follow-up, ADR 0047's 2026-08-04 amendment), but
the cost is **measured, per-pod-local, and not a fleet-wide reconnect storm**
(issue #248). `crates/mqttd/tests/roll_cost.rs` drives the chart's exact motion
(SIGUSR1 drain → exit → restart over the same PV → rejoin) on every PR and prints
these numbers; the nightly upgrade suite prints the same per-roll figures under
two-binary skew.

**What one rolled pod costs** (measured on a 3-node cluster under acked `QoS` 1
load; the client-facing cost scales with the rolled pod's share, not the fleet):

- **Reconnects: the sessions the pod hosted — nothing else.** Its
  directly-connected clients plus the clients other nodes relocated to it at
  CONNECT time ([ADR 0005](adr/0005-session-affinity.md)) — ≈ 1/N of the fleet
  under even placement (measured: 4 of 9 clients when 1 of 3 nodes rolls; the
  other clients kept their TCP connections through the whole roll and kept
  receiving). A full N-pod roll therefore reconnects each client roughly **once,
  spread across the roll** — not N fleet-wide storms.
- **Drain-to-exit: sub-second when replicas are caught up** (measured 0.3–0.4 s).
  The drain *verifies* rather than copies ([ADR 0043](adr/0043-elastic-cluster-resize.md)),
  so it scales with replica lag, not data size — budget
  `terminationGracePeriodSeconds` for the lagging-replica worst case.
- **Restart-to-readmission: seconds** (measured 5–11 s to full membership + a
  ready lease group on every node).
- **`QoS` 1 publishes into a moving group are refused, never silently dropped:**
  acks are withheld for a seconds-scale ownership-takeover window (measured
  worst ≈ 5 s mid-roll) and publishers retry. The mechanism is the *withheld* ack,
  not a promise about acks already given: while a node cannot durably append for a
  group, it answers with silence and the publisher resends (see the rehome bullet
  below for the live-session case).
  **The lease-move window is now covered (issue #294):** a committed-lease move
  with no membership change — an assigner rebalance, a lease-leader change, a
  paced resize drain — arms the same cluster-wide eager window a membership
  change arms, on every durable node within a reconcile tick. During it, a
  publish matching nobody is **held** to an honest resolution rather than acked,
  a peer's forward is answered `Failed` ("cannot say, retry") instead of
  `Stored`, and the new owner's own armed scan materialises the session inside
  the same window — so the old node's release and the new owner's claim happen
  together instead of racing across two 30-second cadences. **The stated
  residual:** if the owner never claims within the window (dead mid-move, or the
  session expired there), a later publish reaches the documented
  no-known-subscriber ack-and-drop arm — closing that needs the per-session
  witnessed-release protocol (exit 1 in #294, recorded in ADR 0043's 2026-08-18
  amendment as the follow-up shape). Do not read this bullet as "an `Accepted`
  always means stored" in that residual case — see also the co-subscribed
  narrowing above (issue #305).

  **And the co-subscribed form of that window is wider (issue #305):** when a filter
  has more than one subscriber, `Accepted` means the message was stored (or
  delivered) for **at least one** subscriber owed it — not for every one. A publish
  matching both a live subscriber and a durable session whose group is mid-move is
  acked on the live delivery while the moved session's copy is stored nowhere, with
  no refusal, log line, or metric. The sole-subscriber form withholds the ack
  (fail-closed); the co-subscriber is what hides it, because the ack ledger is one
  boolean, not per-obligation. Pinned by
  `a_co_subscribed_filter_releases_the_ack_while_a_moved_durable_copy_is_lost`,
  which fails the day the promise is strengthened; the per-obligation ledger is
  future work recorded in the ADR 0041 amendment (2026-08-17).
- **A straggler that resumes into the readmission window is rehomed, promptly**
  (issue #284, delivered): a client that resumes in the seconds around the rolled
  pod's readmission can be placed on the group's *interim* owner — the ring hands
  the readmitted pod its groups back a couple of seconds after it turns Ready, and
  relocation is decided once, at CONNECT. That pod now **closes the connection
  itself** within a second or two of the ownership move (v5 clients get DISCONNECT
  `0x9C` Use another server), so the client relocates on its next CONNECT rather
  than waiting out a keepalive on dead air. Measured on the three-node roll harness
  (`roll_cost`, three runs, 2026-08-15): 1 of 9 clients rehomed per roll, 0 clients
  left to discover the problem themselves, worst post-roll `QoS` 1 ack stall **0.2 s**
  (0.1-0.2 s across four runs; it was 26 s before the fix, with no self-heal at all if the client never
  reconnected). Watch `mqttd_session_rehomes_total{reason="stale-owner"}`; a handful
  per roll is normal.
- **The close touches the connection and NOTHING else, so no publish is acked into
  the void.** The closing node keeps routing — and keeps advertising — the session's
  subscriptions afterwards, exactly as it did before the close, until its own
  inherited-session scan releases them on the pre-existing cadence. While it holds
  them, a `QoS` ≥ 1 publish toward that session is answered exactly as before the
  fix: the durable append is refused (`not the owning node for this group`) and the
  **publisher's ack is withheld**, so it retries. That holds at every entry point,
  including a publisher on a third node, where the fan-out reaches both nodes and the
  old node's failure withholds the ack even if the new owner's copy was stored first.
  **The cost, stated:** for as long as the old node holds the routing, *both* nodes
  advertise the session's filters, so publishers to those filters keep retrying even
  once the session is healthy on its owner. Inside a roll that is **about two seconds** —
  measured 1.8-2.4 s on the three-node roll harness (reconnect the closed client
  immediately, then publish toward its topic from a third node until the ack stops
  being withheld); the readmission's membership change arms eager scans on every
  node, which is what keeps it seconds rather than the 30 s cadence below. For a lease move
  with **no** membership change (an assigner rebalance, a lease-leader change, or a
  paced elastic-resize drain) it is up to the 30 s reconcile cadence. Releasing sooner
  was considered and rejected: the release is not witnessed by the new owner, so
  accelerating it widens a window in which a publish is *acked* with nothing stored —
  a bounded lie in place of an unbounded honest refusal.
- **Each rehome close publishes the session's Last Will.** A server DISCONNECT is
  not a client DISCONNECT, so the spec keeps the will armed ([MQTT-3.1.2-8],
  §3.14.4) — consistent with session takeover and `evict`, and with the fix for
  issue #265. **A roll therefore emits one LWT per rehomed session, and a
  scale-out/scale-in emits roughly one per moved session** (paced: at most 32
  closes per node per second, `mqttd_session_rehomes_total{reason="deferred"}`
  counts each session that had to wait, once). Suppress device-offline alerting while
  `mqttd_session_rehomes_total{reason="stale-owner"}` is climbing; treat that
  counter as the suppressor signal. Honouring the MQTT 5 Will Delay Interval
  cluster-wide is the follow-up that would remove the false event — it needs the
  delay and its cancellation to survive the client reconnecting on a *different*
  node, which no peer frame expresses today.

**Failure detection during the roll from 1.1.0.** From 1.2.0 a node asks a suspected
member once more, directly, before declaring it dead, so a member that is out of
reach for just under two seconds is not declared dead (two seconds less twice the
network's latency; it follows from the release's timings.
[TROUBLESHOOTING](TROUBLESHOOTING.md#the-log-says-membership-peer-suspect-or-peer-dead-about-a-broker-that-is-running)
has the arithmetic, and the metrics that show the question being asked:
`mqttd_swim_last_probes_total` by outcome; `mqttd_swim_stalls_total` and
`mqttd_swim_stalled_milliseconds_total` for a node whose own membership task was not
scheduled; `mqttd_swim_awareness`).
A 1.1.0 node answers that question and does not ask it, and a verdict it reaches is
adopted by the upgraded nodes like any other: while the roll is in progress a short
outage of one member can still end in a 30 s `DEAD` verdict, less often with each node
upgraded (in simulation at 14 nodes, a 1.5 s outage: 16 runs of 32 with every node on
1.1.0, 11 with half upgraded, 5 with one node left, none after). Nothing needs to be
done about it; it is one more reason not to leave a roll half finished.

**Pacing.** The chart already enforces the safe motion — OrderedReady +
RollingUpdate roll one pod at a time and the PDB (`maxUnavailable: 1`) stops a
node drain from taking two. Keep it that way (never parallelize a roll), let each
pod reach Ready before the next (the StatefulSet controller does this for you),
and for very large fleets budget the LB and auth path for ≈ fleet/N reconnects
per rolled pod rather than the whole fleet.

A one-at-a-time roll does **not** trip the min-replicas write floor: with two of three
members live the replica set holds two copies and the write quorum already required two
acks, so the default (derived) floor of 2 refuses nothing. The floor is capped at the
replication factor, so this holds in wider topologies too — on 5 or 7 nodes it is still 2.
See the monitoring table's *Durable writes refused* row for the condition that would trip
it, and [TROUBLESHOOTING](TROUBLESHOOTING.md) for the symptom and the remedy.

**Rolling back across the write-floor change.** `durable.min_replicas` widened from an
integer to integer-or-`"majority"`, and `docs/mqttd.example.toml` ships the word form. A
config carrying `min_replicas = "majority"` is a **type mismatch** for the previous
release, and `runtime.config_unknown_keys = "warn"` does not rescue type mismatches
([ADR 0058](adr/0058-one-dot-zero-stability-contract.md) §E). If a config must stay readable by the
release you might roll back to, spell the floor as an integer or omit the key entirely —
omitting it takes the same derived default.

## Running the operator (optional)

Everything on this page works with the plain chart — the operator
([ADR 0055](adr/0055-kubernetes-operator.md)) is the *optional* reconciler for the parts
that are multi-step reactions to observed state: split-brain **fencing**, brownout
**PVC expansion** (with the watermark following the volume), and continuous
status/conditions (`kubectl get mqc`) from the same `/statusz` you would read by hand.
Every destructive remediation is **opt-in per cluster and alert-only by default**, and
no remediation can delete data — the operator's RBAC has no PVC `delete` verb, and the
nightly e2e asserts that with `kubectl auth can-i`.

**Install** (one release per namespace that runs brokers — the RBAC and the watch are
namespaced by design):

```sh
helm install mqttd-operator deploy/helm/mqttd-operator -n <ns>
kubectl -n <ns> apply -f deploy/helm/mqttd-operator/example-mqttdcluster.yaml
```

The operator image is cut by the same release pipeline as the broker — signed
(cosign, keyless), SBOM-attested, reproducible ([RELEASING](../RELEASING.md)) — and the
chart forward-pins the first release that publishes it (`v0.9.1`, the same
gate-proven pin as the compose default; until that tag is pushed the image is not on
GHCR). Render parity between the operator and the chart is a per-PR CI gate: both
produce the same objects for equivalent inputs, so switching paths is not a migration.

**Upgrading:** `helm upgrade` updates the operator, but Helm never upgrades CRDs it
installed from `crds/` — after upgrading, apply the CRD for the new version yourself:
`kubectl apply -f deploy/crds/mqttd.io_mqttdclusters.json` (from the release's tag).

**CRD stability posture:** `mqttd.io/v1alpha1`. The schema is pinned in CI — a golden
test regenerates it from the operator's own Rust types and fails on any drift, and the
chart's packaged copy must be byte-identical — so within a release the installed schema
is exactly the tested one. Pre-1.0 the schema may still change **between** releases
(`v1alpha1` means exactly that); changes are called out in release notes, and the
chart-only path remains the stability-conservative choice until the CRD graduates.

## Backup and disaster recovery

Quorum replication is the primary recovery story, and it is a good one: a lost node's
state rebuilds from survivors (wipe-and-rejoin). It is a **durability** story, not a
**backup** story — it does not protect you from operator error, a bad migration, or
correlated corruption, because every replica faithfully replicates the mistake. That is
what backups are for ([ADR 0062](adr/0062-online-backup-and-restore.md), issue #249).

### What the online export guarantees — and what it does not

An export is taken from the **live** node. Nothing is stopped, no client is disconnected,
and no second store handle is opened. It is **not** an instant, and the difference matters
when you plan a recovery. The guarantee, in one sentence:

> Every fact durably committed before the export's `started_unix_ms` is present; facts
> committed inside `[started_unix_ms, finished_unix_ms]` may or may not be; facts
> committed after `finished_unix_ms` are not.

Both instants are written into every file's trailer, so the window is a number you can
read, not a promise you have to trust. It is **one-directional**: the uncertainty is only
ever "a fact from inside the window may be missing", never "a fact that was never committed
is present". Within the window two stronger properties hold: retained messages are one
atomic whole-store snapshot, and each session is a self-consistent record whose queue and
metadata cannot skew in the dangerous direction (worst case is a redelivery that MQTT
already permits, never a reused packet id). There is **no cross-store atomic cut and no
cluster-wide instant** — the ADR says why, from the code.

**Three sentences that bound the whole feature:**

- **A per-node export is one node's readable state** — the sessions this node owns, plus
  its view of retained state. In a cluster a foreign session answers `NotOwner`, so no node
  can export the whole cluster, and the file name carries the node id.
- **A cluster backup is the SET of every node's export**, taken close together. Each node
  writes into its trailer the client ids it skipped as owned-elsewhere, and into its header
  the members it could see, so the set's completeness is *checked* at restore time rather
  than left to your bookkeeping.
- **A restore rebuilds DATA, not identity and not consensus.** Sessions (with their
  subscriptions, owner binding, offline queues, packet-id high-water and both QoS-2
  windows) and retained values come back. Cluster id, node ids, the lease/Raft log and
  `replicas.redb` do not: the target cluster keeps its own identity and elects its own
  leaders, and each node imports the slice the *new* ring gives it.

### Configuration

```toml
[backup]
dir = "/var/backups/mqttd"   # MQTTD_BACKUP_DIR — a volume SEPARATE from node.data_dir
every_secs = 3600            # MQTTD_BACKUP_EVERY — 0 (default) = on demand only
keep = 7                     # MQTTD_BACKUP_KEEP — kept per node id
```

`--check-config` refuses three shapes: a `backup.dir` inside `node.data_dir` (exports there
would grow the volume the disk watermark protects, counted by nothing), `every_secs > 0`
with no `dir`, and `keep = 0`. It validates the *setting*, **not the volume** — a
nonexistent or unwritable `backup.dir` passes `--check-config` and fails at the first run,
with the path and the OS error in the log, `/statusz`'s `backup.last_error`, and
`mqttd_backup_runs_total{outcome="error"}`. Take one backup by hand after a config change
rather than discovering it at 03:00.

Files are written `0600`, fsynced, then renamed into place as
`mqttd-backup-<node-id>-<YYYY-MM-DD_HHMMSS>-<mmm>.ndjson` (UTC, milliseconds included so two
exports in one second are two files); a `.ndjson.partial` file is an interrupted run, never
read by a restore and never counted by retention. The name is sortable, but a **restore
orders by the header's `created_unix_ms`, never by the file name** — renaming a file changes
nothing.

**An export never overwrites another export.** If the name it would take is already on disk,
it waits for the clock to leave that millisecond — so the file name *and* the recorded
`created_unix_ms` are both distinct, which matters because a restore **refuses** a directory
holding two exports of one node with the same `created_unix_ms` ("which one is newer is not
decidable"). Two consequences you can meet:

- `backup: no free export name for node … after 1000 ms` — exports are being produced faster
  than a millisecond-stamped name can distinguish them. Nothing was written. Slow the
  schedule; a sub-second backup cadence is not a supported shape.
- `backup: REFUSED to overwrite <file>` — the name was free when the run started and had been
  claimed by the time it finished writing. Nothing was published, and the run's own data is in
  the neighbouring `.ndjson.partial`, which the next run cleans up. Seeing this repeatedly
  means two things are exporting into one directory for the same node id (two processes
  sharing a `backup.dir`, most likely) — give each node its own, or its own directory.

Both are counted as `mqttd_backup_runs_total{outcome="error"}` and surface in `/statusz`'s
`backup.last_error`, so the RPO alert fires rather than a generation being lost quietly.

#### The backup directory on the surfaces this repo ships

Neither shipped deployment surface mounts one by default — **it is an opt-in you add**, and
both need a writable path *outside* `node.data_dir`:

**Helm.** The chart ships no backup volume and no `MQTTD_BACKUP_*` plumbing, so on a default
install there is nowhere to write and `mqttd --backup` exits `2`. Add it through the
chart's existing extension points (verified with `helm template`); a separate PVC, because
an `emptyDir` would put the backup on the pod it is protecting:

```yaml
# values.yaml — pair this with a ReadWriteMany PVC named mqttd-backups
extraEnv:
  - name: MQTTD_BACKUP_DIR
    value: /var/backups/mqttd
  - name: MQTTD_BACKUP_EVERY
    value: "3600"
extraVolumes:
  - name: backups
    persistentVolumeClaim:
      claimName: mqttd-backups
extraVolumeMounts:
  - name: backups
    mountPath: /var/backups/mqttd
```

`readOnlyRootFilesystem: true` does not block this: it makes the *root* filesystem
read-only, and a mounted volume stays writable (the data PVC works the same way). Note the
`check-config` init container is not given `extraEnv`, so these settings are validated by
the broker at startup rather than by the init container.

**systemd.** `deploy/systemd/mqttd.service` is `ProtectSystem=strict` with
`ReadWritePaths=/var/lib/mqttd` only, so the example `dir = "/var/backups/mqttd"` is
unwritable there by construction. Grant it with a drop-in rather than editing the shipped
unit:

```sh
install -d -o mqttd -g mqttd -m 0700 /var/backups/mqttd
systemctl edit mqttd            # writes /etc/systemd/system/mqttd.service.d/override.conf
# [Service]
# ReadWritePaths=/var/backups/mqttd
systemctl daemon-reload && systemctl restart mqttd
```

Then add `MQTTD_BACKUP_DIR=/var/backups/mqttd` to `/etc/mqttd/mqttd.env`. Keep the path off
the data volume — that is what `--check-config` enforces — and remember the export is
plaintext data-plane content (see the gap list below).

### Taking a backup

Run it **on every node**, ideally close together:

```sh
# In the container (distroless: no shell needed, this IS the entrypoint binary).
# --config is REQUIRED wherever the broker's own settings live in a file rather than in the
# environment — the Helm chart renders node.data_dir into /config/mqttd.toml, and without
# it `--backup` cannot load an effective config and exits 2.
kubectl exec mqttd-0 -- mqttd --backup --config /config/mqttd.toml
```

`--backup` signals the broker (`SIGUSR2`, `--pid` default `1`) and waits for a new file to
appear under `[backup] dir` (`--timeout` default `3600` seconds). It prints the path it
wrote and exits `0`; `1` on timeout; `2` on a usage error, a config that will not load, no
`[backup] dir`, or a pid it cannot signal. A schedule (`every_secs`) does the same thing on
a timer. Copy the directory off the node's volume — an export sitting on the disk you are
protecting against is not a backup.

**`SIGUSR2` is safe on a node with no `[backup] dir`.** The handler is installed
unconditionally at startup, so a monitoring or cron rollout that lands before the config
does logs `SIGUSR2 received … but no [backup] dir is configured` and keeps serving, instead
of terminating the broker (which is `SIGUSR2`'s default disposition).

### RPO and RTO

Both are formulas whose terms this repository measures:
[docs/benchmarks/BACKUP-RESTORE.md](benchmarks/BACKUP-RESTORE.md) (development-grade, one
host — read its preamble).

- **RPO ≤ `every_secs` + W**, where `W` is the export's own window width. Measured:
  **W = 51 ms for a 21,000-record node** (1,000 sessions × 10 queued + 10,000 retained, 256 B
  payloads, release build, one developer machine), so at any sane schedule the RPO *is* the
  schedule. Every run records its own `W`: `finished_unix_ms − started_unix_ms` in the file's
  trailer, and `backup.window_ms` on `/statusz`. `mqttd_backup_duration_ms` is the **whole
  run's** wall clock — the reads *plus* the write, fsync and rename — so it is an upper
  bound on `W`, not `W` itself; alert on it if you want a single series, and read the
  trailer when you want the exact number.
- **RTO ≈ fresh-cluster start + records / durable-write rate.** The second term dominates:
  every restored record is one fsync (plus a quorum round-trip in cluster mode), and there
  is deliberately no batch path. Measured on that host: **162–173 records/s single-node**
  over two consecutive runs, i.e. ~2 min for 21,000 records and ~10 min for 100,000. Treat
  the *shape* as the guidance and the constant as yours: an earlier session on the same host
  measured 74 records/s at the same fixture, and a different developer machine measured 3×
  again. Re-run the harness on your own volume. The record count is the trailer's
  `sessions + queued + retained`, summed over the set.

**Alert on the age of the last successful export, or the RPO is fiction:**

```promql
time() - mqttd_backup_last_success_timestamp_seconds > 2 * 3600
  and mqttd_backup_last_success_timestamp_seconds > 0
```

The `> 0` guard is not optional: a node with no backup configured exports a literal `0`,
so a bare comparison fires on every default installation and tells you nothing. A run that
fails deliberately does **not** advance that series (it increments
`mqttd_backup_runs_total{outcome="error"}` instead), so a partially-readable node shows up
as a stale backup rather than as a fresh lie.

### Restoring

A restore rebuilds **data** into a **fresh** cluster. It never merges into a serving one.

1. Stand up a new cluster with **empty** data dirs (no `sessions.redb`, `retained.redb`,
   `replicas.redb`, `lease.redb` — the node refuses otherwise).
2. Put **every** node's export in one directory, reachable by every node. **One cluster's
   exports only**: a set naming two `cluster_id`s is refused, but a directory holding only
   the *wrong* cluster's set restores that cluster — check a header's `cluster_id` before
   you point at it (`head -1 <file>`).
3. Set, on every node:
   ```
   MQTTD_RESTORE_FROM=/restore          # a file or a directory
   MQTTD_READY_MIN_MEMBERS=3            # = your node count, so the import waits for the
                                        #   assembled ring before placing sessions
   ```
4. Start the nodes. Each verifies the whole set first (format stamp, sha-256, one
   generation per node, a single cluster id, coverage), then waits for the durable plane,
   then imports the sessions **it** owns; the others are imported by their owners from the
   same files. `/readyz` reports `NotReady` with reason `restore-in-progress` and no client
   port is bound until the import finishes; `/statusz` carries a `restore` block, and
   `mqttd_restore_state` is `1` while it runs, `2` on success, `3` on failure. Any failure
   exits the process non-zero: a broker never starts on a half-imported store.
5. Check `mqttd_restore_state == 2` **and HTTP 200 from `/readyz`** on every node,
   then let clients reconnect. Import completion alone is not readiness:
   `/readyz` and `/statusz` expose `startup_complete`, which stays false until all
   configured client listeners have bound (#597).

**Leave `MQTTD_RESTORE_FROM` in place afterwards.** A completed restore writes a
`restored-from` stamp (a JSON record of the source, the instant, the files, the set digest
and anything forfeited) into the data dir, and the node's next ordinary start — a
reschedule, an OOM kill, a rolling upgrade — reads it, reports
`backup.restore_from is INERT this boot`, and starts normally on the data it already holds.
Pointing an already-restored node at a *different* source is refused: that would be a merge.

**A normal rejoin is not a backup import.** Keep the surviving disk state, but do
not assume that its former ownership is still valid. If ownership moved while the
node was down, current committed leases and replica epoch fences govern access;
legitimate ownership requires recovery against the current replica history before
serving. An old epoch is not authority, but it is not a reason to wipe committed
data. The import stamp grants permission to reopen the volume, not to reclaim
sessions from their current owner.

**Several generations in one directory are fine.** `keep` defaults to 7, so the directory
you copied off the volume normally holds several exports per node. The restore selects the
**newest export of each node** by its header's `created_unix_ms`, logs the older ones as
`superseded`, and never merges two generations record by record. Two exports of one node
sharing a `created_unix_ms` are refused, naming both.

#### If a node's data AND its export are both gone

The coverage check refuses an incomplete set by default, which is right almost always — and
wrong in exactly one case: the disaster took a node's volume *and* the copy of its export,
so an all-or-nothing check would hold the surviving nodes' backups hostage to the one file
that no longer exists. The escape hatch says what it costs:

```
MQTTD_RESTORE_PARTIAL_ACCEPT_DATA_LOSS=1      # backup.restore_partial_accept_data_loss
```

Only `1`, `true`, `on` or `yes` enables it — a flag that forfeits data is not turned on by a
stray value. With it set the restore **imports the surviving nodes' data and FORFEITS
everything the missing nodes held**: their sessions, those sessions' queued messages, and
any retained topic no surviving node had cached. It warns at startup, warns again naming
every forfeited node and client id, records
`PARTIAL (data forfeited): …` in `/statusz`'s `restore.detail`, and writes `"partial": true`
with the forfeited names into the `restored-from` stamp permanently. Unset it once the
restore is done, so the next incident starts from the safe default.

#### What a restore refuses

Every refusal imports **nothing** and exits non-zero. The **data dir** is judged first,
before a file is opened: store files with no `restored-from` stamp to explain them, or a
stamp naming a different source. Then the **set**: a `format_version` newer than this build
(naming the build that wrote the file) or older ("no migration path exists from pre-1.0 formats"); two
exports of one node with the same `created_unix_ms`; a missing or malformed trailer, a
sha-256 that does not match the bytes, a trailer saying the export was incomplete, or an
unknown record kind; exports from two different clusters, naming both ids; and finally a
set missing a member's export or a session named as owned-elsewhere and present nowhere
(unless the partial opt-in above is set). An interrupted restore is **not** resumable —
start again on an empty data dir.

### Not covered by 1.0 (read this before you rely on it)

These are deliberate gaps, not oversights. Each has a reason in
[ADR 0062](adr/0062-online-backup-and-restore.md):

1. **Lease/Raft state (`lease.redb`) is never exported or restored.** It holds the
   persisted vote and log; re-injecting them is a consensus-safety violation, not a
   recovery. Lease-group recovery = rejoin from survivors, or found a fresh cluster and
   import.
2. **Cluster id and node id are provenance only** — recorded in the export so you can
   prove where it came from, never written back. Restoring them would manufacture a second
   cluster carrying a live cluster's identity. The consequence is that the *target* cluster
   is never verified against the backup's `cluster_id`: mixing two clusters in one
   directory is refused, but restoring the wrong cluster's complete set is not detectable.
3. **Replica copies (`replicas.redb`) are not exported.** A session another node owns is
   unreadable here; it is a coverage entry, not data.
4. **No cluster-wide consistent instant.** Per-node windows make the skew visible instead
   of asserting it away. Run the exports close together.
5. **A session that changed owner between two nodes' exports may be in neither** — the
   coverage check catches it and refuses the restore rather than losing it silently.
6. **No restore into a live or non-fresh node**, no selective per-session restore, no
   point-in-time recovery, no incremental/differential backup (every export is full).
7. **A partial restore is lossy by definition and is not a supported steady state.** It
   exists for the one disaster above; what it forfeits is named in the log and in the
   stamp, and nothing later reconciles it.
8. **The bridge spool is out of scope.** `mqttd-bridge` holds acked-but-unforwarded
   messages in its own redb spool; that is a different process's durable state.
9. **Non-durable state is not exported**: QoS 0 queues, live connection state, topic
   aliases, pending wills.
10. **Config, ACLs, PKI, passwords are not exported.** That is GitOps' job and
    `--check-config`'s gate.
11. **A node with no durable store refuses to export.** A file that looks like a backup of
    nothing is worse than an error.
12. **The export file is plaintext data-plane content** — every retained payload, every
    queued message, every client id and owner subject. It is created `0600`, and it is as
    sensitive as the broker's data volume: encrypt it at rest, restrict the directory, and
    treat a shared backup volume as a lateral-movement path.

### Rolling back across the `[backup]` section

`[backup]` is a **new config section**, so a config file carrying it is a config with an
unknown key for the previous release — and the default `runtime.config_unknown_keys =
"refuse"` fails that load. Unlike a type mismatch this one *is* rescuable: set
`config_unknown_keys = "warn"` (or `MQTTD_CONFIG_UNKNOWN_KEYS=warn`) on the release you
might roll back to, or configure backups through `MQTTD_BACKUP_*` env vars, which an older
binary simply ignores. Nothing on disk changes: no store schema version moves and the
export lives outside the data dir, so a rollback needs no data migration
([ADR 0062](adr/0062-online-backup-and-restore.md), [ADR 0058](adr/0058-one-dot-zero-stability-contract.md) §E).

### The byte-level path, still supported, as the complement

For what the online export deliberately does not cover — lease/Raft state, or an exact
image of one node — snapshot the volumes of a **stopped** node (redb files are only
crash-consistent, not application-consistent, while running) or use storage-class volume
snapshots; restore by recreating the StatefulSet over the restored PVs with the same pod
names. The cost is the reason it is no longer the only path: stopping a node means a full
decommission drain, whose measured per-pod cost is issue #248's, and during it the cluster
runs one replica short. Use it deliberately, not as routine DR.

## Day 0, 1 and 2 from the command line

Everything below runs from the `mqttd` binary itself, so it works in the distroless image
(`kubectl exec <pod> -- mqttd …`). The `--admin` verbs need the [admin API](#the-admin-api-adr-0081).

**Day 0: before the first boot**

| Question | Command |
|---|---|
| Is the config valid? | `mqttd --check-config --config mqttd.toml` |
| …and will it start on *this* host (files readable, binds free)? | `mqttd --check-config --preflight --config mqttd.toml` |
| What will it actually run with (file + env + defaults)? | `mqttd --print-config --config mqttd.toml` (secrets fingerprinted) |
| Are the certificates right (chain, key match, expiry, SANs)? | `mqttd --check-tls --config mqttd.toml` |
| A password-file line | `mqttd --hash-password alice` |

**Day 1: bring-up**

| Question | Command |
|---|---|
| Is this node live and ready? | `mqttd --probe /readyz` |
| Did every node join, on one cluster id, one version, one config? | `mqttd --admin cluster` (the `summary` block) |
| Does every node see the same membership? | `mqttd --admin placement` |
| Which certificate identity and role do I have? | `mqttd --admin whoami` |
| Is the policy right for a device before it connects? | `mqttd --admin authz device-7 publish devices/device-7/temp` |
| First backup | `mqttd --backup` |

**Day 2: running it**

| Question | Command |
|---|---|
| Which clients are here, from where? | `mqttd --admin clients [--prefix p] [--user u] [--source 10.1.]` |
| Why is this session's queue growing? | `mqttd --admin session <client>`, `mqttd --admin backlog` |
| Who receives this topic? | `mqttd --admin subscribers <topic>` |
| Why is this client denied? | `mqttd --admin authz <user> <action> <target>` |
| What retained data is there? | `mqttd --admin retained --prefix p` |
| Is the running config the committed one? | `mqttd --admin config` (`file_checksum`) |
| Did my config change take? | `mqttd --admin reload` (outcome, or 409 with the reason) |
| Get a misbehaving client off | `mqttd --admin kick <client>`; delete its session: `purge` |
| Stop new connections to a node (keep the current ones) | `mqttd --admin cordon` / `uncordon` |
| More logging for 15 minutes | `mqttd --admin log-override 'mqttd::hub=debug' --ttl 900` |
| What are the rules doing, and is the file on disk the one running? | `mqttd --admin rules` (`--json`: `digest`, `file_digest`) |
| Change the rules on this node (a listed writer) | `mqttd --admin rules-apply rules.toml --if_match <digest>` |
| Remove a node for good | `mqttd --decommission`, then revoke its certificate ([procedure](#removing-a-node-for-good)) |
| Renew a node's certificate (systemd) | `gen-certs.sh renew --lifetime <N>h <node>`, install, `systemctl reload mqttd` |

## The admin API (ADR 0081)

The full references are [ADMIN-CLI.md](ADMIN-CLI.md) (every command) and
[ADMIN-API.md](ADMIN-API.md) (every endpoint); this section is the operator's summary.

**Try it first.** `scripts/admin-e2e.sh up` starts a three-node cluster in Docker with the
admin API on every node and prints the exports that point `mqttd --admin` at it (viewer and
operator certificates included); `scripts/admin-e2e.sh test` checks every command below
against it, through the CLI and through curl; `down` removes it. `scripts/admin-e2e.sh
scenarios` runs the incidents this section is for, each on a fresh cluster and observed
through the admin API: a node dying, a partition, scale-out, decommission, a split brain,
queued messages outliving their owner, takeover, revocation and credential removal
reaching live sessions, config drift, role boundaries, a cordon-restart-uncordon drill,
quotas, an expiring log override and the audit trail. It runs nightly in CI.

An authenticated HTTPS listener for questions `/statusz` cannot answer and for a short
list of audited actions. It is **off unless `admin.bind` is set**, and it is never the
health or metrics listener.

```toml
[admin]
bind = "0.0.0.0:9443"
cert = "/etc/mqttd/admin/server.pem"      # server certificate for this listener
key = "/etc/mqttd/admin/server.key"
client_ca = "/etc/mqttd/admin/ca.pem"     # issues admin client certificates
viewers = ["CN=oncall"]                   # every read
operators = ["CN=sre-lead, O=example"]    # reads + actions
```

- **Who may call.** Every request presents a client certificate from `client_ca`. Its
  subject is matched against `viewers` and `operators`: an entry is the whole subject
  (`CN=sre-lead, O=example`) or `CN=<name>` for any subject with that Common Name. A
  subject in neither list gets `403 forbidden`. The lists hot-reload with the rest of the
  config. So do the listener's certificate, key and CA: a reload rebuilds them, and a
  broken one rejects the reload and keeps the running TLS
  ([rotating them](ADMIN-API.md#turning-it-on)). Only the bind and peer port are
  restart-scoped. On a cluster node the
  cluster CA is trusted too, and a node certificate that is in no list gets the `peer` role,
  which can read only the node's own state (so any node can answer for the cluster). Use a
  dedicated admin CA for `client_ca`: if it is the cluster CA, every unlisted certificate it
  issued is admitted as `peer` instead of refused.
- **Audit.** Every request, reads included, is one `admin.request` record:
  `role=viewer GET /admin/v1/node -> 200`, with the certificate subject.
- **Errors.** `{"error":{"code":"forbidden","message":"…"}}`; scripts match on `code`
  (`forbidden`, `not-found`, `method-not-allowed`, `bad-request`, `too-large`, `timeout`;
  the rules endpoints add their own, listed in [ADMIN-API.md](ADMIN-API.md#errors)).

`mqttd --admin <verb>` is the client, in the same binary, so it works in the distroless
image (`kubectl exec <pod> -- mqttd --admin node`):

```sh
export MQTTD_ADMIN_URL=https://mqttd-0.mqttd:9443
export MQTTD_ADMIN_CA=/etc/mqttd/admin/ca.pem          # verifies the server
export MQTTD_ADMIN_CLIENT_CERT=~/.mqttd/oncall.pem
export MQTTD_ADMIN_CLIENT_KEY=~/.mqttd/oncall.key
mqttd --admin whoami          # the subject and role the broker sees
mqttd --admin node            # this node's state (the /statusz body)
mqttd --admin node --json     # the raw JSON
mqttd --admin cluster         # every node, from any node
mqttd --admin placement       # this node's membership view; do the others agree
mqttd --admin help            # every verb
```

**The cluster view.** `mqttd --admin cluster` on any node returns one row per member:
whether it replied (and if not, why), version, readiness, cluster id, member count, lease
role and epoch, replica lag in groups, brownout, quarantine, SWIM isolation, decommission,
config checksum and peer protocol. A summary says whether every replying node agrees on
the cluster id (the split-brain check), version, config and membership. A node that
does not answer is a row with `replied: false`, never a missing row.

The answering node asks each peer's admin listener directly: at the host of the peer's
cluster-bus address and `admin.peer_port` (default: the port of `admin.bind`), presenting
its own cluster certificate. For that to work:

- run the admin listener on **every** node, with the same port (or set `admin.peer_port`);
- the node needs `[cluster.peer_tls]` (without cluster TLS its peers are listed as not
  queryable);
- each node's admin server certificate must chain to the admin client CA or the cluster
  CA and name the node's cluster-bus host. The simplest way is to serve the admin listener
  with the node's cluster certificate: `admin.cert = <peer_tls.cert>`,
  `admin.key = <peer_tls.key>`.

A node's cluster certificate, in no role list, is admitted as the `peer` role: it can read
that node's own state, and nothing else.

**Clients and sessions.** These answer from the node you ask (the sessions it holds, the
retained messages it serves); `mqttd --admin cluster` lists every node's admin address.

```sh
mqttd --admin clients --prefix sensor-            # sessions by client id, 100 per page
mqttd --admin clients --user alice                # connected as this principal
mqttd --admin clients --source 10.1.              # connected from these addresses
mqttd --admin clients --cursor sensor-0419        # the next page (next_cursor)
mqttd --admin session sensor-0420                 # subscriptions, in flight, backlog, will, owner
mqttd --admin subscribers plant/7/temp            # who here receives a publish to this topic
mqttd --admin backlog --top 10                    # the sessions with the most messages waiting
mqttd --admin retained --prefix plant/            # count and bytes, then topics (no payloads)
```

- `session` reports `owner_node` (where placement puts the session). For a disconnected
  persistent session it also reports `queued` from the session store, counted up to 10 000
  (`queued_capped: true` beyond that).
- `--user` and `--source` match connected clients only; `--source` is a prefix of
  `ip:port`, and a relocated session has no source (the address is the relaying node).
- Payloads are never returned: not for retained messages, not for a Will (its size is).
  The exceptions are the operator-only rules routes: `rules/test` returns what rules
  render from the message you send it, and a rule's last error, which an operator sees
  in full, can quote a value from a payload.
- Listing and ranking visit every session on the node, once per request, on the hub's
  loop. That is milliseconds for tens of thousands of sessions; on a node with millions,
  prefer `--prefix` and a small `--limit`.

Each variable has a flag (`--url`, `--ca`, `--cert`, `--key`, `--server-name`). Without a
URL, the CLI uses `admin.bind` from the local config, and without a CA, `admin.client_ca`.
These variables configure the client, not the broker, so they are not in
[CONFIGURATION.md](CONFIGURATION.md).

**What is it running, and did my change take?** `config` shows the effective config
(defaults < file < `MQTTD_*` env) with every secret value replaced by a `sha256:`
fingerprint, plus `file_checksum`: the SHA-256 of the config file, the value to compare with
the committed file. `reload` (operator role) runs the reload `SIGHUP` runs and says what
happened:

```sh
mqttd --admin config --json | jq .file_checksum
mqttd --admin reload
#   applied           true
#   changed_sections  limits, security
#   requires_restart  -
mqttd --admin reload          # after a bad edit: exit 1
#   mqttd: 409 reload-rejected: config: TOML parse error at line 3 …
```

A rejected reload keeps the running config and policy, as `SIGHUP` does. `requires_restart`
lists the changed sections that are staged but not live (listeners, TLS material, the
cluster, …). Reloads are serialized: `SIGHUP`, the file watcher and the API never
interleave. The request itself carries nothing: the file is the only input.

**Removing a client.** Two operator actions, on one client id:

```sh
mqttd --admin kick dev-0042     # disconnect; the session (subscriptions, queue) stays
mqttd --admin purge dev-0042    # disconnect if connected, then delete the session and its queue
```

- `kick` closes the connection as a revocation eviction does: an MQTT 5 client receives
  `DISCONNECT` with reason `0x98` (Administrative action), a 3.1.1 client just loses the
  connection. It is a server-side close, so the client's Will is published. A client that
  reconnects is admitted again; to keep it out, change its credentials or ACL and reload.
- `purge` deletes the session everywhere it is kept: subscriptions, in-flight state, the
  queued messages and the durable copy. A persistent reconnect then starts clean
  (`session_present = 0`).
- Either can be run on any node. The node you ask acts if it holds the client; otherwise
  it asks the session's placement owner, then every other node (under its cluster
  certificate, carrying your subject), and the answer says `forwarded_to`. A clean session
  stays on the node the client connected to, which is why the owner alone is not enough.
  Both nodes audit it. A forwarded action is never forwarded again.
- `404 not-found` means the owner holds no session or connection for that id.

**Taking a node out of rotation without draining it.** `cordon` (operator role, this node
only) refuses every new connection at accept and makes `/readyz` report not-ready, with
`"cordon":{"active":true,"reason":"cordoned-by-operator"}`, so load balancers and
Kubernetes Services stop sending new clients; `/livez` stays healthy, so nothing restarts
it. Connected sessions are untouched. `uncordon` reverses it.

```sh
mqttd --admin cordon --url https://mqttd-2.mqttd:9443
mqttd --admin cluster                 # the node shows ready: false
mqttd --admin uncordon --url https://mqttd-2.mqttd:9443
```

It is not persisted: a restart comes back uncordoned. Refused connections count as
`admission_rejected{reason="cordon"}`. To move the connected clients off too, follow with
`kick`, or use `--decommission` to remove the node for good.

**More logging for an incident, without a restart.** `log-override` (operator) replaces
the tracing filter for a while, then the configured one (`RUST_LOG`, default `info`) comes
back on its own:

```sh
mqttd --admin log-override 'mqttd::hub=debug' --ttl 900   # 15 minutes; at most 3600
mqttd --admin log-level                                   # base, override, seconds left
mqttd --admin log-reset                                   # restore now
```

The filter uses `RUST_LOG` syntax. Audit records always keep logging: every override
carries `audit=info`, and a filter that names the `audit` target is refused. `/statusz`
shows an active override (`log_filter.override`, `remaining_secs`), and a newer override
replaces an older one along with its timer. It is not persisted.

**Why is this client denied?** `authz` asks the live policy, the one the last reload
published, and names the rule that decides. It changes nothing.

```sh
mqttd --admin authz device-7 publish devices/device-7/temp
mqttd --admin authz bob subscribe 'secret/#' --groups ops,dev
mqttd --admin authz tenant-a connect tenant-a-17           # connect rules: target = client id
mqttd --admin authz device-7 publish fleet/c1/x --client c1  # what %c expands to
```

The answer is `allowed`, the deciding `rule` (its index in `[[rules]]`, from 0, its
effect, the pattern as written and after `%i`/`%c` substitution) and a one-line `reason`:
a deny that won, the allow that granted, or the policy default. Groups are taken as given,
because at runtime they come from the authenticator. For `connect`, the session-owner
guard (ADR 0031) still applies on top of the policy.

## Shipping the audit trail to a SIEM

The audit chain (auth results, ACL denials, admin acts — hash-chained per boot)
exports as RFC 5424 syslog over TCP with `audit.syslog = "host:port"`
(`MQTTD_AUDIT_SYSLOG`), one JSON object per record. Ship to a localhost relay
(rsyslog/vector/fluent-bit) that owns the TLS hop to your collector.

Three things to wire on the SIEM side, all specified in
[AUDIT-SCHEMA.md](AUDIT-SCHEMA.md):

- **The boundary alert**: every chain must end with `audit.shutdown` and every
  genesis must follow one — a chain that just stops is a crash or a suppression.
- **De-duplication on `(boot, seq)`**: delivery is at-least-once across
  reconnects.
- **Verification**: `scripts/audit-verify.py <captured stream>` reproves the
  whole chain with no secret — run it when the trail's integrity is questioned,
  not just believed.

The export never blocks the broker: past the bounded queue it sheds-and-counts
(`audit_export_dropped` — alert on non-zero; the shed is also visible downstream
as a `seq` gap).

## The hub thread (ADR 0092)

The hub is one loop per node, and its time per message sets the node's ceiling: a lone
32-vCPU node carries no more durable QoS 1 than a lone 4-vCPU one (ADR 0092, the AWS runs
in `docs/benchmarks/RIG2-RESULTS.md`). The loop is a task of the shared runtime, where it
dispatches about 83% of wall-clock at its ceiling on Ice Lake; the rest is its own worker
running the connection writers and append lanes it has just woken, which is work, not
waiting. Moving the loop to an OS thread of its own (`node.hub_thread = true`,
`node.hub_core = N` to pin it; ADR 0092 D1, withdrawn by Amendment 1) is available as an
experiment and is **off by default**: on the rig it turned every hand-off out of the hub
into a remote wake through the runtime's injection queue, deliveries waited 17 ms for their
connection task instead of 10 µs, and a lone `m6i.8xlarge` fell from 88,700 to 68,600
msg/s with its ack p99 at half a second.

- **Where it runs:** `mqttd_hub_thread_info{thread="dedicated"|"shared",core="N"|"none"} 1`,
  one live series; `/statusz` has the same under `hub`.
- **Is the hub the limit?** `mqttd_hub_dispatch_seconds` summed over its classes, per
  second, is the share of wall-clock the loop spent dispatching. A loop that keeps up
  carries a queue (`mqttd_hub_queue_depth`) in the low thousands at most; one whose busy
  share has stopped growing while the queue grows is at its ceiling, and the node needs
  the work per message and the hand-offs per message cut (ADR 0092 T3, T4), not more cores
  and not a thread of its own. `bench/scale/rig2/hub-model.py` reads the same figures from
  a rig run's scrapes.
- **How often it hands its worker back:** `mqttd_hub_yields_total{shard}`. A loop yields
  every 64 commands while its queue is shallow and every 1,024 once the queue holds
  `node.hub_yield_deep` commands (`MQTTD_HUB_YIELD_DEEP`, 1,024 by default; `0` keeps
  every 64) — the queue is the latency then, and a yield buys nothing but the wake that
  brings the loop back (ADR 0093 Amendment 3). Yields a second against commands a second
  shows which regime a loop is in.
- **What sharing the routing costs, with `node.hub_shards` above 1:**
  - **Copies:** `mqttd_hub_routing_publish_seconds{shard}`. Each shard copies the routing of
    the clients it owns to the node's other shards at the end of a batch in which it changed
    (ADR 0093 Amendment 4). The histogram's count is the copies.
  - **How big they get:** a copy grows with the shard's subscriptions, about 5 ms for 10,000
    device subscriptions. So under constant churn a shard spaces its copies, waiting about
    nine copies' time after each, which caps copying near a tenth of its time.
  - **Answers wait:** `mqttd_hub_routing_answer_wait_seconds{shard}`. A SUBACK, UNSUBACK or
    CONNACK waits for its shard's next copy. On a busy shard that is at most a batch. Under
    constant churn it can be up to about ten copies' time: about 50 ms at 10,000 device
    subscriptions a shard, about 0.8 s at 100,000.
  - **Freeing:** old copies are freed on the board's reaper thread, not on any shard. Its queue
    holds two copies per shard of the node. When it is full, a shard frees the next copy
    itself, so old copies never pile up in memory; `mqttd_hub_routing_free_inline_total{shard}`
    counts those frees. Each one stalls the shard for about half a copy, so this counter
    should stay at zero.
  - **One shard:** nothing is copied and nothing waits.

## Overload: bounded hub ingress (ADR 0082)

Each node routes every publish through one hub loop. When publishers offer more than the
hub can route, the excess waits in the hub's queue. Before ADR 0082 that queue had no
bound: the #504 cloud run grew it to 2.5M commands and 10 GB, and the node froze at its
cgroup `MemoryHigh`. Now a node under overload **slows its publishers instead of growing**:

- **Control first.** The hub dispatches control traffic (completions, acks, the durable
  plane, the `/livez` ping, admin) before data (publishes, subscriptions, session
  lifecycle). `/livez` and consensus keep answering under overload.
  `mqttd_hub_lane_depth{lane="control"|"data"}` shows the split.
- **Client publishes take byte credit** from the node pool (`MQTTD_HUB_INGRESS_BYTES`)
  and a per-connection cap (`MQTTD_CONN_INGRESS_BYTES`) before they are queued. A
  connection without credit **stops reading its socket**, so the publisher waits in TCP.
  Under `MQTTD_INGRESS_OVERLOAD=shed-qos0` a `QoS` 0 publish is dropped and counted
  instead. `QoS` 1 and 2 always wait. Knobs and sizing: [SIZING](SIZING.md).
- **Peer `QoS` 0 is shed, never paused.** A peer link also carries consensus, so its reads
  never stop. A peer's `QoS` 0 publish that finds the pool full is dropped and counted.
  Peer `QoS` ≥ 1, retained forwards and control frames are never charged.
- **A paused client that hangs up is reaped at once**, with its Will fired. Keepalive is
  not enforced while the broker itself is pausing a connection.

**What healthy overload looks like** (the T6 cloud acceptance, 2-4× the knee):
- `in_use` sits at `capacity`, and the hub queue stops near the pool's command count;
- RSS stays flat and every scrape answers;
- after the load drops, the node returns to its baseline without a restart.

That is the design working. The alerts below say a node is **spending real time there**.

**What to do when a node lives at its credit ceiling:**
1. **Confirm it is the hub.** Look for `in_use` at `capacity` together with a deep
   `mqttd_hub_lane_depth{lane="data"}`. If the hub is shallow and only one connection
   pauses, that publisher is bursting past its own 1 MiB cap, which is working as
   intended.
2. **Spread the load:** add nodes, move publishers, or re-shard topics. A bigger pool
   only buys a longer queue (more memory and latency), not more throughput. Size it
   against the memory watermark, not against the overload.
3. **Pick the overload behaviour deliberately.**
   - `pause` (the default) is lossless, but clients with a short PINGREQ timeout
     reconnect during long pauses.
   - `shed-qos0` keeps `QoS` 0 producers moving and drops their excess telemetry
     instead.
4. **Check the hub itself.** A slow hub (see *Hub loop held*) fills the pool at any load.

## Rules (ADR 0083)

The rule engine's reference is [RULES.md](RULES.md), which starts with a two-minute
walkthrough; tested recipes are in [RULES-COOKBOOK.md](RULES-COOKBOOK.md). This is the
operating summary. The engine is in releases from `v1.2.0`.

- **Configure** with `[rules] file` (`MQTTD_RULES_FILE`). The file is per-node operator
  configuration, like the ACL file: ship the same file to every node. Rules are written in
  that file only; a `[rules.<id>]` table in `mqttd.toml` refuses the boot as an unknown
  key. On Kubernetes, mount it from a ConfigMap ([KUBERNETES.md](KUBERNETES.md#rules));
  under systemd or Docker Compose, see
  [RULES.md § Shipping the rules file](RULES.md#shipping-the-rules-file). A release binary
  ignores `MQTTD_RULES_FILE` without a word: a broker running rules logs
  `rule engine: rules loaded` at startup.
- **`jq` and WebAssembly modules are off unless you ask for them** (ADR 0086). A rules
  file that calls `jq` loads only where `[rules] jq = true` (`MQTTD_RULES_JQ=1`), which
  is per node and read at startup: set it on every node, and restart, before such a
  file arrives. Both `jq` and a module a rules file declares (`[functions.<name>]`) run
  as compiled code, which the shipped systemd unit's `MemoryDenyWriteExecute=true`
  forbids: set it to `false` in a drop-in there; the container image and the Helm
  chart need nothing ([RULES.md](RULES.md#what-jq-needs-from-the-host)). Where the host
  forbids it the rules file fails to load and names the setting; nothing crashes.
  The first load of rules that call `jq` takes about half a second longer, once per
  process (the log says `its WebAssembly module is compiled` with `took_ms`). Watch
  `mqttd_rule_function_errors_total{function,kind}` for calls stopped at a limit and
  `mqttd_rule_module_instances{module}` for calls running long at once: nothing caps
  their number, only the time each may take (`[rules] function_max_ms`, ten seconds
  unless set, which no rule or payload can raise), so keep that ceiling,
  `jq_default_timeout_ms` and each module's `timeout_ms` low and a memory limit on the
  process ([HARDENING.md](HARDENING.md), H-7.12 to H-7.15).
- **Validate before you roll:** `mqttd --check-rules <file>` loads the file as the broker
  does and lists every rule (id, enabled or disabled, `FROM`, action count) under a line
  carrying the file's SHA-256. With no file it loads the effective configuration first
  and checks its `rules.file`, so a configuration error is reported instead.
  `mqttd --rule-test --sql '…' --topic … --payload …` shows what a statement outputs; a
  `$events` statement runs against a sample event (`--event` picks one).
  `mqttd --check-config --preflight` loads the rules file too.
- **Change** by editing the file and reloading: `SIGHUP` (`systemctl reload mqttd` under
  the shipped unit; `docker kill --signal=HUP <container>` for a container, whose image has
  no shell), the `MQTTD_CONFIG_WATCH` watcher, which stats the rules file (the Helm chart
  sets `config_watch_secs = 30`), or `mqttd --admin reload` / `POST /admin/v1/reload`,
  which needs the mTLS admin listener ([ADMIN-CLI.md](ADMIN-CLI.md#config-reload)). The
  reload is validate-before-swap: a
  rules file that does not load rejects the **whole** reload with `rules: …` and the
  running rules stay. That includes an ACL or credential change made in the same reload:
  a broken rules file holds back an urgent revocation until it is fixed, so check the
  rules file before you reload, and look for `security reload REJECTED` after. At boot, a
  rules file that does not load refuses the start.
- **Watch them over MQTT** ([ADR 0084](adr/0084-watching-and-editing-rules-live.md);
  [RULES.md § Watch and edit rules live](RULES.md#watch-and-edit-rules-live)).
  `[rules] sys_interval_secs` (`MQTTD_RULES_SYS_INTERVAL`, off by default) makes each node
  publish every rule's counts, rates, last activity and last error kind on
  `$SYS/brokers/<node>/rules/<id>`, and a summary on `$SYS/brokers/<node>/rules`: the
  running digest and the last reload's trigger, outcome and error **kind**. A client needs
  an ACL grant for `$SYS/brokers/+/rules/#` (HARDENING.md H-3.5). The messages are QoS 0,
  never retained, and live only: never queued for an offline persistent session or shared
  subscriber, so they cost no storage write, and each expires after two intervals (10 s at
  least). They take node-pool ingress credit: under load the rest of a tick is skipped and
  counted in the summary's `stats_dropped`, not queued. With 1,024 rules at a 1 s interval
  that is 1,025 messages a second per node, in `mqttd_publish_received_total{qos="0"}` like
  any publish; 10 s or more is plenty for a dashboard.
- **Rules that keep state** ([ADR 0085](adr/0085-rule-state-store.md);
  [RULES.md § State](RULES.md#state-what-a-rule-remembers)). See [Rule state](#rule-state)
  below for what to watch.
- **The trace** (`[rules] trace`, `MQTTD_RULES_TRACE`) copies the messages rules see —
  payloads up to 1 KiB, client ids, usernames — onto
  `$SYS/brokers/<node>/trace/rules/<id>`, at most `trace_rate` (default 20) records per
  rule per second, plus as many `no_result` ones, and max(`trace_rate`, 200) per node; like
  the statistics, they are live only, and expire after 10 s. It is a debugging tool: turn
  it on for the minutes you need, through a reload, and off again. Turning it on logs a
  WARN. With no ACL file or an ACL whose default is `allow`, it also logs an `INSECURE:`
  line, and logs it again only if that reason changes while the trace is on. Whoever may
  subscribe to a rule's trace topic reads what that rule's `FROM` matches. Dropped records
  are counted in the summary's `trace_dropped`.
- **Change them through the admin API**, optionally. With `[rules] admin_writers`
  (`MQTTD_RULES_ADMIN_WRITERS`) naming certificate subjects that also hold the operator
  role, `mqttd --admin rules-apply <file> --if_match <digest>` replaces the rules file and
  `rule-delete` removes one rule, and `PUT /admin/v1/rule` inserts or updates one
  ([ADMIN-API.md § Rules](ADMIN-API.md#rules)). The broker writes the file atomically,
  with the old file's mode (a file it creates is `0600`), keeps the previous one as
  `<file>.prev`, and reloads (trigger `admin-rules`); each write that changes the file is
  a `rules.write` audit record. Writes are per node, so apply them to every node and
  check `same_rules` in `mqttd --admin cluster --json`. They need a rules file in a
  directory the broker may write, so they do not fit the Helm chart's ConfigMap or a
  GitOps-managed file, which would also overwrite them: keep `admin_writers` empty there.
  `<file>.prev`, beside the rules file on the broker's host, is the file before the last
  write.
- **Suggested alerts for these:**

  ```promql
  increase(mqttd_security_reloads_total{outcome="rejected",trigger="admin-rules"}[10m]) > 0
  ```

  A rules write whose reload was refused: the file on disk is not the one running, and
  the next reload of any kind will try it again. In the SIEM, notify on every
  `rules.write` record (who, which rule, old and new digest), as on operator actions
  (HARDENING.md H-8.5), and on the log line `rule trace is ON` outside a planned
  debugging window (the line reads `rule trace is ON: every rule's evaluations — … are
  copied onto $SYS/brokers/<node>/trace/rules/<id> (ADR 0084) …`, target `mqttd::rules`,
  logged when the trace turns on). With no ACL file or `default = "allow"`, it is followed
  by `INSECURE: the rule trace is on and …`, which is logged again only when that reason
  changes while the trace is on, not at every reload.

  ```promql
  increase(mqttd_publish_dropped_total{reason="reserved"}[10m]) > 0
  ```

  A message in the broker-reserved `$SYS/` tree reached the hub on a path other than the
  broker's own, and was dropped. After a rolling upgrade has finished, that is a peer still
  forwarding client `$SYS` publishes: an older node, or a forward that is retained, QoS 1
  or 2, or names this node, logged only at DEBUG. During a restore, it is a retained `$SYS`
  value from an old backup that was skipped (WARN `restore: skipped a retained value …`).
  Otherwise it is a bug. Client publishes into `$SYS` are not counted here: they are
  `acl.deny.publish` audit records. A Mosquitto bridge's
  `$SYS/broker/connection/<id>/state` is not reserved, so its traffic is never counted
  here.
- **Drift:** `mqttd_rules_info{checksum}` is the file's SHA-256 (the same value
  `--check-rules` prints). More than one checksum at 1 across the cluster means nodes
  evaluate their own clients' publishes differently. A checksum replaced by a reload stays
  exported at 0, which is why the query filters on `== 1`:

  ```promql
  count(count by (checksum) (mqttd_rules_info == 1)) > 1
  ```

- **Failing rules:** `mqttd_rule_evaluations_total{rule,result="failed"}` counts
  statements that raised an error, and `mqttd_rule_actions_total{rule,result="failed"}`
  actions that failed (a bad rendered topic, `${.}` of binary data, a per-message limit, a
  refused or dropped message). Watch both: a rule whose every republish fails passes every
  evaluation. Each logs one WARN per rule per 10 s with the error (`rule SQL failed …` or
  `rule action failed …`); a rule's further failures in that window are at DEBUG. A failed
  rule never fails the message: the original is still routed.

  ```promql
  sum by (rule) (rate(mqttd_rule_evaluations_total{result="failed"}[5m])) > 0
  sum by (rule) (rate(mqttd_rule_actions_total{result="failed"}[5m])) > 0
  rate(mqttd_publish_dropped_total{reason="brownout"}[5m]) > 0
  ```

  The third catches what the first two cannot: a durable copy a brownout refuses to a
  message derived from an event or a Will, whose action still counts `ok` (it was
  routed). It counts every brownout-dropped copy, a Will's included, not only a rule's.
  A brownout during a rolling restart also means the restarting node does not wait for
  its `shutdown` presence messages to reach other nodes (see Shutdown below), so this
  alert firing then is a reason to check that they arrived.

  These series are on `/metrics`, which is served only on `listeners.health_bind`
  (`MQTTD_HEALTH_BIND`) or `listeners.metrics_bind` (`MQTTD_METRICS_BIND`).
- **Load:** rules run on connection tasks, so their CPU shows up as connection-task CPU,
  not as hub-loop time. A derived message is routed like any publish, so a rule that
  doubles your message count doubles the routing load and the
  `mqttd_hub_lane_depth{lane="data"}` it causes. Derived messages are charged to their
  publisher's ingress credit, so a rule-heavy publisher reaches its credit cap (and
  pauses) sooner — size `MQTTD_CONN_INGRESS_BYTES` for the publish plus what its rules
  derive. A publish whose derived messages find no credit gives back its own and waits
  for the whole charge, paused like any publish (it appears in
  `mqttd_ingress_paused_seconds`), so waiting connections never hold credit between
  them. The charge is clamped to one connection's cap, so the pool bounds the hub's
  queue in bytes only within a factor for rule-heavy traffic: a batch can carry up to
  4 MiB plus five times its payload while being charged at most one cap. What
  client/session events and Wills derive is charged to no connection's credit; each event
  or Will is bounded by the per-message limits instead (at most 1,024 messages carrying at
  most 4 MiB, plus four times a Will's payload). A rule on `$events/session/subscribed`
  runs once per granted filter, so a SUBSCRIBE with many filters raises many events.
- **Brownout:** a QoS 1/2 publisher's ack waits for its derived messages but answers
  with the original's own fate. A derived message that needs storage is refused like any
  growth write and counted as a failed action, while its original is still acked; an
  original the hub refuses routes none of its derived messages. Expect
  `mqttd_rule_actions_total{result="failed"}` to climb during a brownout. What client
  events and Wills derive is routed ungated, as a Will is: a durable copy the brownout
  refuses shows in `mqttd_publish_dropped_total{reason="brownout"}` instead, and its
  action still counts `ok` (it was routed).
- **Shutdown:** a graceful stop raises `$events/client/disconnected` with reason
  `shutdown` for each connection it drains. The messages rules derive from those events
  are routed, and stored where they are owed (a persistent session's queue), before the
  broker exits; what they owe another node is forwarded acked and answered (a node that
  is itself in a brownout refuses such a forward, and is sent it again unacked, which it
  delivers live; a shared group that runs out of members to try gets it unacked at the
  first member tried that is still in the group). The drain ends with a hub barrier that waits for every durable append
  in flight and every publish still awaiting an answer, within `shutdown_grace_secs`; a
  second signal cuts it short. It does not wait for:
  - forwards from a node draining in a brownout, which leaves them ungated (a brownout
    refuses an acknowledged publish owing a durable copy outright, live copies and all);
  - publishes the pending-publish table (65,536 entries, 64 MiB) evicts during the drain,
    logged as `the pending-publish bound evicted messages derived during the drain before
    their peers answered` with the count;
  - a peer link down for the whole drain, which is not redialed: what it owes is lost at
    the deadline, with the WARN `drain grace elapsed with durable appends or peer answers
    still outstanding`.

These rule expressions are recommendations; the chart's `PrometheusRule` does not ship
them.

### Rule state

Rules may keep values between messages (`kv_*`, and EMQX's `kv_store_*` and
`proc_dict_*`). The store is **in memory**: a node that restarts starts empty, and
nothing of it is in a backup. A rules file that uses none creates none.

- **Configure.** Namespaces, their bounds and TTLs are in the rules file
  (`[state.<name>]`). Two settings are the broker's, both read at startup:
  `rules.state_max_bytes` (`MQTTD_RULES_STATE_MAX_BYTES`, 256 MiB; the ceiling for all
  state on the node, `0` = off) and `rules.state_expiry_per_sec`
  (`MQTTD_RULES_STATE_EXPIRY_PER_SEC`, 1,000; the most expiry events a second). Count the
  ceiling in the process's memory limit and under `MQTTD_MEMORY_MAX_BYTES`
  ([SIZING.md](SIZING.md#rule-state)).
- **In a cluster**, a namespace declared `consistency = "eventual"` is held by every node
  and replicated over the peer links (peer protocol 14). Ship the same rules file to
  every node: a node that declares the namespace differently, or not at all, takes none
  of it. Keep the nodes' clocks synchronised: expiries and last-write-wins go by them.
  **Upgrading:** upgrade every node to a release with the rule engine first, then deploy
  rules that use state.
- **What to watch.**

  | Signal | Means | Do |
  |---|---|---|
  | `mqttd_rule_state_keys` near a namespace's `max_keys`, `mqttd_rule_state_bytes` near its `max_bytes` | The namespace is filling | Before it is full: raise the bound, shorten the TTLs, or find what keys fill it (`mqttd --admin state-keys <ns>`) |
  | `mqttd_rule_state_ops_total{result="namespace_full"}` | New keys are refused and the rules that make them **fail** for those messages (`mqttd_rule_evaluations_total{result="failed"}`) | As above. A namespace of expired keys waiting for their events is full too: see the backlog |
  | `…{result="store_full"}` | All namespaces together reached `rules.state_max_bytes` | Raise it (a restart), or lower namespaces' own bounds |
  | `…{result="brownout"}` | New keys refused because the broker is over its **memory** watermark; existing keys still update | The memory brownout is the problem: [Alert: Brownout](#alert-brownout) |
  | `…{result="wrong_type"}` | Two functions of different types use one key | A rule bug: give the keys different prefixes |
  | `…{result="refused"}` | A counter past 64 bits or 256 rows, or a set of 1,024 elements | Delete the key, or key by a time window so that it expires |
  | `mqttd_rule_state_expiry_backlog` growing | Keys expire faster than `rules.state_expiry_per_sec` raises their events, or, in a cluster, the member that raises them is behind. They still count toward the bounds | Raise the pace (a restart), or check the peer links |
  | `mqttd_rule_state_replication_lag_seconds` rising, `…_pending` high | A peer link is slow or down; reads on that node are stale by that much | Look at the peer link (`mqttd --admin cluster`, and the `links` a namespace shows in `mqttd --admin state`). Nothing is queued per link, so memory does not grow |
  | `mqttd_rule_state_replication_refused_total{reason}` | This node did not take what a peer sent: `namespace_full`/`store_full`/`brownout` (no room here: this node holds fewer keys than the others), `declaration`/`undeclared` (the rules files differ between nodes), `clock_skew` (the sender's clock is over 60 s ahead), `malformed` (mixed builds, or a bug) | Make the rules files and the bounds the same on every node (`mqttd --admin cluster --json`, `summary.same_rules`); fix the clock; report `malformed` |
  | `mqttd_rule_state_dictionary_refused_total` | A connection's `proc_dict_*` dictionary was refused room | As `store_full` or `brownout` |

- **Look at it:** `mqttd --admin state` (every namespace with its bounds, counts and, for
  an `eventual` one, how replication stands), `state-keys <ns>`, `state-get <ns> <key>`,
  `state-del <ns> <key>` ([ADMIN-CLI.md](ADMIN-CLI.md#state-state-keys-state-get-state-del)).
  Each node answers for its own copy. With `[rules] sys_interval_secs`, the same counts
  are on `$SYS/brokers/<node>/rule_state/<namespace>`.
- **A reload** keeps the keys of namespaces that are still declared, and **drops** those
  of a namespace that is no longer declared and of a rule that is gone or renamed. A
  reload that would change a namespace's `consistency` is refused.
- **A restart loses state.** On a rolling restart of a cluster, an `eventual` namespace
  is given back to each node by the others as it returns; a `local` one, and everything
  when all nodes stop together, is gone. Counters start at zero and devices that were
  already silent raise no expiry event until they have spoken again.
- **Not built yet:** a bulk purge and a change of expiry on stored keys (planned, ADR
  0085 T13 to T15), `strong` consistency, and a snapshot to disk.

## Write elision on the durable QoS 1 path (ADR 0089)

`durable.write_elision_ms` (`MQTTD_DURABLE_WRITE_ELISION_MS`) is `50` by default since
1.3.0, and `0` turns it off. With a window of 30–50 ms, a QoS 1 delivery to an online persistent subscriber is sent at once and
**held**. It is written only if the subscriber's PUBACK does not arrive inside the window.
The publisher's ack waits for that PUBACK or the quorum write, whichever comes first.
**What an acknowledgement means does not change:** the message is either durable on a
quorum, or every session it was owed to has acknowledged it.

**Choosing the window.** It must cover the subscriber's acknowledgement tail under load,
not its mean.
- **The tail is longer than the mean:** a few milliseconds on average can be tens of
  milliseconds at the tail near a cluster's knee.
- **Too short, and nothing is saved:** a window shorter than the tail writes most
  deliveries anyway. That's why the default is 50 ms (the dated sweep that chose it:
  [elision-window-n3-2026-10-21.md](../bench/scale/elision-window-n3-2026-10-21.md)).
- **Longer costs nothing for a subscriber that keeps up,** because a held delivery is
  discharged at its PUBACK.

**What the broker does on its own:**
- A session that misses the window three times in a row is written directly for 2 s.
- Past three quarters of the per-node bound (16,384 deliveries or 64 MiB), new holds get
  half the window.
- At the bound, new deliveries are written.
- Under brownout or a drain, everything held is written at once.
- A delivery whose topic has a write in flight for the same session waits behind it,
  unsent, and is sent and held when that write lands (ADR 0089 Amendment 3). It is
  written instead when a later delivery on the topic takes the durable path, when its
  session detaches, under brownout or a drain, or when its session is no longer eligible
  at the landing.

**What to watch:**

| signal | reading |
|---|---|
| `mqttd_durable_elided_total` | deliveries the subscriber acknowledged inside the window, never written |
| `mqttd_durable_elision_fallback_total{reason}` | held deliveries written after all: `timeout` (the window ended), `disconnect`, `brownout`, `drain`, `head` (written before a later durable delivery on the same topic); and deliveries that waited behind a write and were written after all: `head`, `disconnect`, `brownout`, `drain` as above, `behind` (the session was no longer eligible when the write landed), `failed` (the write they waited behind failed; the publisher retries) |
| `mqttd_durable_elision_hold_seconds` | how long a discharged delivery was held: the subscribers' acknowledgement latency, censored at the window |
| `mqttd_durable_elision_backoff_total` | sessions backed off for missing the window |
| `mqttd_durable_elision_behind_total` | deliveries that waited, unsent, behind a write in flight on their topic instead of being written too (Amendment 3) |
| `mqttd_backlog_read_back_total` | times a persistent session's flow-control backlog was full and its newest messages were left in its log, to be read back as it catches up, instead of its oldest being dropped (ADR 0041, 0041-T19). Durable store and data directory only. A rising rate is a subscriber that keeps falling behind: its surplus is in its log and counts against `MQTTD_MAX_QUEUED_MESSAGES` |
| `mqttd_delivery_outbound_wait_seconds` | how long a QoS 1 or 2 delivery waited in its subscriber's outbound queue before the connection took it for the socket |
| `mqttd_delivery_flushed_seconds` | how long from the hub's hand-off of a QoS 1 or 2 delivery until the socket write carrying it completed (one sample per write, its oldest delivery): the broker's whole part of the hold on the way out. A hold far above it and `puback_hub_wait` is spent on the wire or in the subscriber |
| `mqttd_puback_hub_wait_seconds` | how long a subscriber's PUBACK waited between its connection reading it and the hub acting on it: the broker's part of the hold on the way back |
| `/statusz` → `write_elision` | `window_ms`, `elided`, `written`, `discharged_x100` (the share of held deliveries discharged, ×100), `backoffs`, `behind` |

**If most deliveries are still written:**
- **Mostly `timeout` fallbacks:** the window is shorter than the subscribers' tail. Look at
  the hold histogram's upper buckets, and lengthen the window toward 50 ms.
- **Few fallbacks of any reason:** deliveries are not being held at all, because they are
  ineligible. Typical causes are a session with a write in flight on the same topic, a full
  receive quota, or QoS 2 (never held).

## Session scans and quarantined sessions

A clustered node re-reads the durable sessions it owns on a scan: at boot, during a
takeover, and every 30 s while its routing view is unsettled (always, with durable
sessions). While a scan has not read everything, the node holds the PUBACK of each QoS 1
publish that matches no session it knows. One session it owns but cannot read would
otherwise hold those acks for as long as it stays unreadable (issue #1049), so a session
unread for two minutes of scans is **quarantined**:

| signal | reading |
|---|---|
| `session scan incomplete` (WARN) | the first incomplete scan and every tenth, naming the sessions and errors |
| `durable session QUARANTINED` (WARN) | a session is no longer waited for, with its client id and error |
| `quarantine lifted` (WARN) | it read again |
| `mqttd_sessions_quarantined` | how many are quarantined now |
| `/statusz` → `session_quarantine` | `count`, and `sessions` (`client`, `error`) for the first 64 |
| `mqttd_routing_unsettled{reason="scan-incomplete"}` | `1` while the scans hold acks; `0` once every unread session is quarantined |

While a session is quarantined, a publish whose only match is a subscription of it the
node never read is acked and not stored for it. One that matches a subscription the node
knows is still withheld. `/readyz` does not change. See
[TROUBLESHOOTING](TROUBLESHOOTING.md#one-node-never-acknowledges-qos-1-publishes-session-scan-incomplete)
for the procedure.

## Monitoring for the operator (and humans)

The signals the future controller will reconcile on
([ADR 0054](adr/0054-operator-facing-state-surface.md)). This page is the
**runbook**: each row has a matching heading, and the Helm chart ships the same
expressions as a `PrometheusRule` (`metrics.prometheusRule.enabled`, default
off because the CRD is not on every cluster). Production Grafana dashboards
live in [`deploy/observability/grafana/`](../deploy/observability/grafana/) —
not only inside the experimental `demo/` stack.

**Shared subscriptions, load distribution.** With `MQTTD_SHARED_PREFER_LOCAL`
(default **on** since #511) a `$share` group's traffic is answered by an online
member on the *publishing* node when one exists. A consumer's share therefore
follows its host node's share of publishers, not even round-robin across the
group. Size the worker pool for that skew; fairness/spillover is #537 Phase 3,
not a spec defect ([CLIENT-GUIDE](CLIENT-GUIDE.md#shared-subscriptions),
ADR 0010/0015 as-delivered notes). For source QoS 0, a known-full local outbound
can now be bypassed before enqueue (#482), using the same packet/byte bounds as
the send path. If no alternative exists it still sheds and counts `outbound-full`.
At any QoS, so is a member whose durable-append lane is full (#1219), as a session's
lane fills while its group moves to a joining node: with no alternative the publish
fails closed and counts `append-backlog-full`, as before. A member on another node is
dealt to without that check; over a link at peer protocol 15 its node refuses a `QoS` 1
or 2 delivery its lane cannot take, and the dealing node moves it to another member, at
most 8 in all, before it fails the publish closed and counts it. Since 1.4.0 a member
on the publishing node that cannot keep up is passed over for one that keeps up. It cannot
keep up while it reads its queue back from its log, while its backlog is full, or, for a
`QoS` 1/2 delivery, while it holds 1,000 unacknowledged messages. With nobody else it keeps
its turn, and under prefer-local the turn stays on the node; a target that also cannot take
the message at all goes to any member that can. No metric counts a passed turn.
`mqttd_backlog_read_back_total` is node-wide and counts only read-backs a live delivery
started (not a resume replay, a full backlog or the unacknowledged count);
`/admin/v1/backlog?top=` lists the members holding the most.
A member on the dealing node (on its dealing hub loop) whose durable writes are failing
(`mqttd_durable_append_failures_total` rising: not the owner any more, or no quorum, as
while its group moves to a joining node; for a QoS 2 member also
`mqttd_publish_dropped_total{reason="outbound-id-write-failed"}`) is passed over the
same way for a delivery that owes an append (a persistent member at QoS 1 or 2): for
about five to six seconds after each failure, then for as long as a delivery to it is
still in its lane, so it is dealt one probe at a time until one is stored or about 30
seconds pass without a failure. With nobody else to take the message it is still dealt
to, and the store answers.
This is not downstream credit: remote capacity is unknown, and bridge live queues
are not covered by the disconnected-spool cap. Track subscriber/downstream receipts,
not enqueue/forward-attempt counters; [evidence and limits](benchmarks/SHARED-CAPACITY.md).

**The observability surface at a glance** (the README's Monitoring section until 2026-10-25):

| | |
|---|---|
| Metrics | Prometheus `GET /metrics` · OTLP push (`MQTTD_OTLP_ENDPOINT`) · bounded labels |
| Probes | `/livez` · `/readyz` (members, lease, decommission) · `/statusz` · `mqttd --probe` |
| Audit | hash-chained JSON; schema + verifier: [AUDIT-SCHEMA.md](AUDIT-SCHEMA.md) |
| Dashboards | Grafana for broker + bridge: [`deploy/observability/`](../deploy/observability/); alert runbooks: [Shipped alerting](#shipped-alerting) below |
| Demo | `cd demo && docker compose up --build` → cluster + Grafana + Prometheus + Alloy at `localhost:3000`; rules live: `demo/rules-live/up.sh` → simulated devices, rule statistics and trace on `$SYS`, a rules editor at `localhost:8070` |

## Shipped alerting

Index of every rule the chart installs. The table is the catalogue; the
sections below are the operator contract. `curl <pod>:8080/statusz` remains
the human-readable superset.

| Condition | Rule | Runbook |
|---|---|---|
| **Split brain** | `count(count by (cluster_id) (mqttd_cluster_info == 1)) > 1` across the fleet | [runbook](#alert-split-brain) |
| **Unexpected founding** | `increase(mqttd_foundings_total[1h]) > 0` after day one | [runbook](#alert-unexpected-founding) |
| **Foreign gossip arriving** | `rate(mqttd_gossip_rejected_total{reason="cluster-mismatch"}[5m]) > 0` | [runbook](#alert-foreign-gossip-arriving) |
| **Node self-quarantined** | `mqttd_refound_quarantine == 1` | [runbook](#alert-node-self-quarantined) |
| **Brownout** | `mqttd_brownout == 1` (page); `sum(mqttd_store_bytes) / mqttd_store_max_bytes > 0.8 and mqttd_store_max_bytes > 0` (warn); `max by (store) (mqttd_store_bytes) / scalar(mqttd_store_max_bytes) > 0.6 and on() mqttd_store_max_bytes > 0` (warn) | [runbook](#alert-brownout) |
| **Backup stale (RPO breached)** | `time() - mqttd_backup_last_success_timestamp_seconds > 2 * <every_secs> and mqttd_backup_last_success_timestamp_seconds > 0` (page) | [runbook](#alert-backup-stale-rpo-breached) |
| **Restore stuck or failed** | `mqttd_restore_state == 1` for longer than the expected RTO, or `== 3` (page) | [runbook](#alert-restore-stuck-or-failed) |
| **Memory pressure short of brownout** | `mqttd_process_resident_bytes / mqttd_memory_max_bytes > 0.9 and mqttd_memory_max_bytes > 0` for 5m (warn) | [runbook](#alert-memory-pressure-short-of-brownout) |
| **Publishers being refused** | `rate(mqttd_quota_rejections_total{reason="brownout-publish"}[5m]) > 0` (the Prometheus label is `reason`; the OTel attribute is `kind`) | [runbook](#alert-publishers-being-refused) |
| **Stuck drain** | `mqttd_decommission_state == 1` and `mqttd_decommission_pending` not decreasing for 10m | [runbook](#alert-stuck-drain) |
| **Replication lag** | `mqttd_replica_groups_tracked - mqttd_replica_groups_current > 0` sustained | [runbook](#alert-replication-lag) |
| **Quorum thinning** | `mqttd_voters < 3` (with `lease_voters = 5`) | [runbook](#alert-quorum-thinning) |
| **Durable writes refused (under-replicated)** | `mqttd_replication_min_actual < mqttd_replication_write_floor` (page); `mqttd_replication_min_actual < mqttd_replication_desired` (warn) | [runbook](#alert-durable-writes-refused-under-replicated) |
| **Sessions rehoming** | `rate(mqttd_session_rehomes_total{reason="stale-owner"}[5m]) > 0` (the Prometheus label is `reason`; the OTel attribute is `kind`) | [runbook](#alert-sessions-rehoming) |
| **Sessions stuck misplaced** | `mqttd_misplaced_sessions > 0` for 2m, or `rate(mqttd_session_rehomes_total{reason="unrelocatable"}[5m]) > 0` | [runbook](#alert-sessions-stuck-misplaced) |
| **Rehome closes being deferred** | `rate(mqttd_session_rehomes_total{reason="deferred"}[5m]) > 0` for 5m | [runbook](#alert-rehome-closes-being-deferred) |
| **Prolonged rotation window** | `mqttd_swim_keys_accepted > 1` for > 1h | [runbook](#alert-prolonged-rotation-window) |
| **Config divergence** | `count(count by (checksum) (mqttd_config_info == 1)) > 1` for > 15m | [runbook](#alert-config-divergence) |
| **Degraded durable plane** | `mqttd_lease_quorum_ack_ms` growing (ADR 0049) | [runbook](#alert-degraded-durable-plane) |
| **Hub loop held** | `histogram_quantile(0.99, rate(mqttd_hub_dispatch_seconds_bucket[5m])) > 0.1` sustained 5m (page) | [runbook](#alert-hub-loop-held) |
| **Acked messages being shed for a slow subscriber** | `increase(mqttd_publish_dropped_total{reason="backlog-overflow"}[5m]) > 0` (warn), alongside `mqttd_backlog_bytes` | [runbook](#alert-acked-messages-being-shed-for-a-slow-subscriber) |
| **Ingress credit saturated** | `mqttd_ingress_credit_bytes{state="in_use"} / ignoring(state) mqttd_ingress_credit_bytes{state="capacity"} > 0.9` for 5m (warn); `histogram_quantile(0.99, rate(mqttd_ingress_paused_seconds_bucket[5m])) > 1` for 10m (warn) | [runbook](#alert-ingress-credit-saturated) |
| **Publishes shed at ingress** | `rate(mqttd_publish_dropped_total{reason="hub-ingress"}[5m]) > 0` for 5m (warn) | [runbook](#alert-publishes-shed-at-ingress) |
| **Append lane saturating** | `mqttd_append_lane_jobs` growing sustained (warn); `rate(mqttd_publish_dropped_total{reason="append-backlog-full"}[5m]) > 0` (page) | [runbook](#alert-append-lane-saturating) |
| **TLS material nearing expiry** | `mqttd_tls_lifetime_spent_ratio >= ignoring(role) group_left() mqttd_tls_expiry_warn_ratio` for 5m (warn); `mqttd_tls_lifetime_spent_ratio >= 0.9 and mqttd_tls_expiry_seconds < 2592000` (page) | [runbook](#alert-tls-material-nearing-expiry) |
| **Durable session quarantined** | `mqttd_sessions_quarantined > 0` (page; the OTel instrument is `sessions_quarantined`) | [runbook](#alert-durable-session-quarantined) |

### Alert: Split brain

**Rule:** `count(count by (cluster_id) (mqttd_cluster_info == 1)) > 1` across the fleet — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** Fence the new founder (see split-brain detection above)

### Alert: Unexpected founding

**Rule:** `increase(mqttd_foundings_total[1h]) > 0` after day one — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** Same — a node founded a second cluster

### Alert: Foreign gossip arriving

**Rule:** `rate(mqttd_gossip_rejected_total{reason="cluster-mismatch"}[5m]) > 0` — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** Contained, but find and fix the re-founded node

### Alert: Node self-quarantined

**Rule:** `mqttd_refound_quarantine == 1` — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** This node re-founded beside a live cluster and took itself out of rotation; it never recovers on its own — wipe and rejoin it (see the founder rule)

### Alert: Brownout

**Rule:** `mqttd_brownout == 1` (page); `sum(mqttd_store_bytes) / mqttd_store_max_bytes > 0.8 and mqttd_store_max_bytes > 0` (warn); `max by (store) (mqttd_store_bytes) / scalar(mqttd_store_max_bytes) > 0.6 and on() mqttd_store_max_bytes > 0` (warn) — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** Expand the PVC / raise the watermark / prune retained. The per-store rule finds which store is eating the budget — the mark is **aggregate on purpose** (`replicas`/`lease` grow from peers' committed appends and from consensus, with no client write to refuse), and the broker itself warns once, naming the store, above 70% of the mark. **Every watermark ratio here needs its guard clause:** an unset mark is exported as a literal `0`, so a bare divide is `+Inf` and fires on the default configuration, and a per-store numerator carries a `store` label the mark does not, so it needs `scalar()` or it matches nothing and never fires. Timing: a transition is seen within `MQTTD_WATERMARK_POLL` seconds (default 10) and within `max(1s, poll/10)` once inside 10% of the mark — which is also how long a *cleared* brownout takes to lift, i.e. how long the publish refusals outlive the pressure

### Alert: Backup stale (RPO breached)

**Rule:** `time() - mqttd_backup_last_success_timestamp_seconds > 2 * <every_secs> and mqttd_backup_last_success_timestamp_seconds > 0` (page) — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** No successful export in two schedule periods. The `> 0` guard is mandatory — an unconfigured backup exports a literal `0`. Check `mqttd_backup_runs_total{outcome="error"}` and the node's log: an INCOMPLETE session scan fails the run on purpose (a file missing sessions is worse than none), so the usual cause is a group that could not be read (no quorum) at export time

### Alert: Restore stuck or failed

**Rule:** `mqttd_restore_state == 1` for longer than the expected RTO, or `== 3` (page) — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** `1` = importing (the node is `NotReady` and its client port is closed, by design); `3` = the restore was refused or failed and the process exited non-zero. `/statusz`'s `restore.detail` and the log carry the reason — a format stamp from another build, a digest mismatch, an uncovered session set, two clusters or two generations in one directory, or a data dir that is not fresh. `2` means completed, and reads `2` on **every later boot too**, because the `restored-from` stamp makes the setting inert; `restore.detail` then says `this boot imported nothing`. A detail beginning `PARTIAL (data forfeited)` means the set was incomplete and imported anyway under `MQTTD_RESTORE_PARTIAL_ACCEPT_DATA_LOSS` — the forfeited nodes and sessions are named there and in the stamp

### Alert: Memory pressure short of brownout

**Rule:** `mqttd_process_resident_bytes / mqttd_memory_max_bytes > 0.9 and mqttd_memory_max_bytes > 0` for 5m (warn) — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** The last warning before the memory axis browns out. The **container/cgroup limit is the ceiling**, not this watermark: check one is actually set (the Helm chart ships `resources: {}`) and that the watermark is 75-85% of it — the gap is the overshoot allowance (`poll x allocation rate`), see [SIZING](SIZING.md)

### Alert: Publishers being refused

**Rule:** `rate(mqttd_quota_rejections_total{reason="brownout-publish"}[5m]) > 0` (the Prometheus label is `reason`; the OTel attribute is `kind`) — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** `QoS` ≥ 1 publish availability is degraded, not silently lost: above the watermark a publish needing a durable append is refused (v5 `0x97`, v3.1.1 no ack + close — cross-node too, as a peer-bus verdict; an older link mid-rolling-upgrade degrades to a withheld ack + close). Re-delivery is the publishing application's decision — a v5 reason ≥ `0x80` completes the packet-id lifecycle, and only a `CleanSession=0` v3.1.1 publisher resends on reconnect. Expand the PVC / raise the watermark / prune retained / let subscribers drain. `mqttd_brownout{axis}` plus `store_bytes` vs `store_max_bytes` and `process_resident_bytes` vs `memory_max_bytes` say which axis; `/statusz` gives the onset timestamp

### Alert: Stuck drain

**Rule:** `mqttd_decommission_state == 1` and `mqttd_decommission_pending` not decreasing for 10m — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** Inspect the drain logs; the grace deadline will fall back to crash semantics

### Alert: Replication lag

**Rule:** `mqttd_replica_groups_tracked - mqttd_replica_groups_current > 0` sustained — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** Node not catch-up-current; takeover from it would be degraded

### Alert: Quorum thinning

**Rule:** `mqttd_voters < 3` (with `lease_voters = 5`) — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** One more loss risks durable writes; restore nodes

### Alert: Durable writes refused (under-replicated)

**Rule:** `mqttd_replication_min_actual < mqttd_replication_write_floor` (page); `mqttd_replication_min_actual < mqttd_replication_desired` (warn) — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** **Page**: a group is below the min-replicas write floor, so durable writes are being REFUSED — QoS≥1 publishers get no ack, redeliver, and are disconnected; retained mutations queue; reads, QoS 0, acked-driven truncation and removal keep serving, but QoS 2 in-flight bookkeeping does not. Corroborate with `mqttd_durable_append_failures_total{reason="unavailable"}` climbing. **Warn**: a group merely holds fewer copies than it should. That's R, capped by the cluster size the node knows it belongs to: a single node that never had a peer wants 1 and doesn't fire, and a cluster that lost a member keeps wanting its full factor, because the count never follows liveness down. Either way: restore the missing members ([TROUBLESHOOTING](TROUBLESHOOTING.md)). Do **not** lower `durable.min_replicas` to silence it unless you are consciously accepting single-copy acks. Non-durable clusters (`durable.enabled = false`) report a floor of 1, so this rule cannot fire there

### Alert: Sessions rehoming

**Rule:** `rate(mqttd_session_rehomes_total{reason="stale-owner"}[5m]) > 0` (the Prometheus label is `reason`; the OTel attribute is `kind`) — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** A node found itself hosting a live persistent session for a placement group it does not own and closed the connection so the client relocates to the owner (issue #284). Expected **in ones after a node roll** — each is one immediate client reconnect, and the alternative was an undeliverable session until the client's keepalive fired. A *sustained* rate means group ownership is churning, or client traffic is being opened before the lease topology has converged onto the voter set — check `mqttd_voters`, `mqttd_lease_epoch` and the *Replication lag* row. **Each close also publishes that client's Last Will**, so suppress device-offline alerting while this counter climbs

### Alert: Sessions stuck misplaced

**Rule:** `mqttd_misplaced_sessions > 0` for 2m, or `rate(mqttd_session_rehomes_total{reason="unrelocatable"}[5m]) > 0` — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** A live persistent session is hosted on a node that does not own its group and **cannot be rehomed**, because the owner's peer-link address is unknown to that node — so ADR 0005's degrade-don't-refuse keeps serving it locally rather than closing it into a reconnect loop. Those sessions **are undeliverable**: every publish toward them is refused and the publisher's ack withheld (`not the owning node for this group` in the hosting node's logs). This is a peer-mesh/gossip problem, not a session problem — check `mqttd_peer_links` against `mqttd_cluster_members` and the peer-link TLS rows

### Alert: Rehome closes being deferred

**Rule:** `rate(mqttd_session_rehomes_total{reason="deferred"}[5m]) > 0` for 5m — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** More sessions want rehoming than the per-tick close cap (32/node/s) allows, so the drain is paced (issue #284). The counter increments **once per session per deferral episode**, so its increase is the size of the backlog, not the number of ticks it took to drain. Expected for a few seconds after a scale-out or scale-in, where ~1/N of groups change owner at once — the cap is also the LWT-storm cap. Sustained means ownership is churning faster than the drain: check the *Sessions rehoming* row's causes

### Alert: Prolonged rotation window

**Rule:** `mqttd_swim_keys_accepted > 1` for > 1h — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** A rotation phase was never closed (see key rotation above)

### Alert: Config divergence

**Rule:** `count(count by (checksum) (mqttd_config_info == 1)) > 1` for > 15m — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** A config roll did not converge; check the stuck pod

### Alert: Degraded durable plane

**Rule:** `mqttd_lease_quorum_ack_ms` growing (ADR 0049) — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** fsync-bound consensus; check disks before sessions are refused

### Alert: Hub loop held

**Rule:** `histogram_quantile(0.99, rate(mqttd_hub_dispatch_seconds_bucket[5m])) > 0.1` sustained 5m (page) — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** Something is blocking the single-threaded hub loop again — every client on the node queues behind it (the head-of-line failure issue #242 removed; the `command` label says which class). Since ADR 0061 the publish path's durable appends, outbound-id records, and packet-id reservations all run off-loop, so a **publish-class tail means an inline await regressed** (the one documented exception: the backlog-overflow eviction truncate — no longer "reachable only past a 10 000-entry backlog" since issue #241, because a low `MQTTD_MAX_BACKLOG_BYTES` makes it fire on ordinary traffic, roughly one on-loop store ack per publish to that subscriber; if you see this tail, check that knob against `MQTTD_MAX_PACKET_SIZE` before hunting a regression. Routing that truncate through the session's append lane is the ADR 0061 residual that removes it); an **ack-class tail** is the documented residual — `truncate_acked`, QoS 2 phase advances (`advance_outbound`), and `clear_outbound` still run on-loop against a degraded store; an **attach-class tail** means replay reads/truncates are degraded — check `mqttd_durable_append_latency_seconds` and the durable-plane rows above

### Alert: Acked messages being shed for a slow subscriber

**Rule:** `increase(mqttd_publish_dropped_total{reason="backlog-overflow"}[5m]) > 0` (warn), alongside `mqttd_backlog_bytes` — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** A subscriber is not keeping up and the broker is truncating **already-acked** messages out of its in-memory flow-control backlog — the publisher was told nothing (issue #241, ADR 0041 T10). Since 1.4.0 (0041-T19), a persistent session on the durable store or a data directory does not fire this: what does not fit stays in its log and is read back, counted on `mqttd_backlog_read_back_total`. Its surplus then counts against the store's queue cap, `MQTTD_MAX_QUEUED_MESSAGES` (on a durable cluster a fixed 100,000 until 0041-T20 wires the setting there), and past that the log drops its oldest (`queue-overflow`). Here it fires for clean sessions, for the in-memory store unless `MQTTD_BACKLOG_OVERFLOW=read-back`, and on any store with `MQTTD_BACKLOG_OVERFLOW=drop-oldest`. On a store with a log it also fires for the newest message with no copy in the log (a Will, a store-rejected delivery or a `QoS` 0 parked for order) when the backlog is full of logged ones, and for live `QoS` 0 shed while a resume replay cut by the bound is under way. The WARN line names which bound fired (`bound="messages"`, `"bytes"`, or `"messages+bytes"` when one arrival tripped both), how many entries went (`dropped`), and the configured caps. Non-zero right after you set `MQTTD_MAX_BACKLOG_BYTES` means the cap is tighter than the subscriber's lag: raise it, or bound memory with `MQTTD_MAX_INFLIGHT_MESSAGES`, which gates the wire window rather than shedding — but note it does NOT remove this risk: the surplus it holds back waits in this same drop-oldest backlog, so a tight in-flight ceiling with a tight backlog bound sheds MORE, not less. `mqttd_backlog_bytes_max` (sampled on the session sweep) is the number to size the cap against — it is the LARGEST single session's backlog, which is what a per-subscriber cap must cover; `mqttd_backlog_bytes` sums every session and is the node's total RAM in backlogs, not a per-subscriber number, and a rising value with a flat counter is the warning *before* shedding starts. `queue-overflow` is a different arm — the DURABLE offline queue — and does not move with this one

### Alert: Append lane saturating

**Rule:** `mqttd_append_lane_jobs` growing sustained (warn); `rate(mqttd_publish_dropped_total{reason="append-backlog-full"}[5m]) > 0` (page) — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** A session's placement group is not keeping up (degraded follower set: each append or QoS 2 outbound-id record is bounded by the 5s replication RPC timeout, FIFO per session — 256 queued jobs max per session, then the NEWEST publish is withheld so its publisher retries; a detach spill past the cap+headroom sheds into this same counter). A `$share` group passes a full member's turn to a member with room (issue #1219), so for a shared subscription this counts a delivery only when no member could take it. For a delivery dealt to a member on another node, the count is then on the node that DEALT it, after every member it was offered to (at most 8) had a full lane: the full lanes are on those members' nodes, so read `mqttd_append_lane_jobs` on every node, not only the one that pages. A peer below peer protocol 15 (1.3.0) is answered as before, and for it the count is on the member's node while the peer's publisher is withheld and retries. Only that group's sessions are affected — connects, subscribes and other groups' publishes keep flowing (issue #242). The degraded-group signals are per-session ones: this gauge/counter pair, `rate(mqttd_publish_dropped_total{reason="outbound-id-write-failed"}[5m])` (a QoS 2 outbound-id record write failed; the delivery is re-queued and retried on the next drain), and end-to-end QoS 2 delivery latency to that group's subscribers — NOT hub dispatch tails, which stay flat by design. Find the degraded group's followers: `mqttd_replica_groups_tracked - mqttd_replica_groups_current`, `mqttd_durable_append_failures_total`, and the *Durable writes refused* row

### Alert: Ingress credit saturated

**Rule:** `mqttd_ingress_credit_bytes{state="in_use"} / ignoring(state) mqttd_ingress_credit_bytes{state="capacity"} > 0.9` for 5m (warn); `histogram_quantile(0.99, rate(mqttd_ingress_paused_seconds_bucket[5m])) > 1` for 10m (warn) — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:**
- **What it means:** the node has spent minutes at its ingress ceiling. The hub is
  behind, and client publishes are waiting for credit, paused in TCP. Under `pause` that
  is lossless, but publishers are slowed, and clients with a short PINGREQ timeout may
  reconnect.
- **Why the ratio needs no guard:** the pool is always exported and never zero.
- **The second rule** catches the other form: pauses long enough to hurt clients, even
  when the pool only touches its ceiling in bursts.
  - Its buckets stop near 3.3 s, so the quantile cannot read higher.
  - `rate(mqttd_ingress_paused_seconds_sum[5m]) / rate(mqttd_ingress_paused_seconds_count[5m])`
    is the mean pause.
  - `rate(mqttd_ingress_paused_total[5m])` is how often pauses start.
- **What to do:** follow the overload steps [above](#overload-bounded-hub-ingress-adr-0082).
  Do not raise `MQTTD_HUB_INGRESS_BYTES` to silence it: a bigger pool is a longer queue,
  not a faster hub.

### Alert: Publishes shed at ingress

**Rule:** `rate(mqttd_publish_dropped_total{reason="hub-ingress"}[5m]) > 0` for 5m (warn) — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:**
- **What it means:** `QoS` 0 publishes are being dropped for want of ingress credit. Two
  sources share the reason:
  - inbound **peer** `QoS` 0 forwards and shared deliveries, which are shed rather than
    pausing a link that also carries consensus;
  - client `QoS` 0 under `MQTTD_INGRESS_OVERLOAD=shed-qos0`.
- **Why it is a warning:** `QoS` 0 promises nothing, so this is a capacity warning, not
  data loss you owed anyone. `QoS` 1 and 2 are never shed here.
- **What to do:**
  - Persistent shedding on one node, while its peers are fine, means it receives more
    remote fan-out than it can route. Rebalance subscribers, or add capacity.
  - Read it alongside *Ingress credit saturated*: the same overload, seen from the
    losing side.

### Alert: TLS material nearing expiry

**Rule:** `mqttd_tls_lifetime_spent_ratio >= ignoring(role) group_left() mqttd_tls_expiry_warn_ratio` for 5m (warn, `MqttdTlsExpiryWarning`); `mqttd_tls_lifetime_spent_ratio >= 0.9 and mqttd_tls_expiry_seconds < 2592000` (page, `MqttdTlsExpiryImminent`) — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:**
- **What it means:** a certificate, CA bundle or revocation list this node has loaded is
  running out. The alert's `role` label says which
  ([the roles](#certificate-lifetimes-what-the-broker-tells-you-adr-0088)), and its
  instance says where. The warning fires at the node's own threshold
  (`tls.expiry_warn_permille`, two thirds of the lifetime by default), which the node
  exports as `mqttd_tls_expiry_warn_ratio`. The page fires when less than a tenth of the
  lifetime and less than 30 days are left, and stays on after expiry
  (`mqttd_tls_expiry_seconds` is then negative).
- **What to do:**
  - Rotate it: replace the file, or find out why whatever renews it did not. The node's
    log names the file and the certificate in it (`TLS material: …`), and
    `mqttd --check-tls` on the node prints every certificate with its time left. The
    broker reloads a replaced file by itself
    ([rotation](#certificate--acl--crl-rotation--automatic)); the alert clears on the
    scrape after the reload.
  - `role="peer"`: this node's own cluster certificate. Do it before the page: at expiry
    the node is out of the cluster — its gossip is dropped, its peer links end within a
    second and no new one forms, with no grace period
    ([what happens at expiry](#certificate-lifetimes-what-the-broker-tells-you-adr-0088)).
  - `role` ending in `_ca`: a CA in that bundle is near its end, and every certificate it
    issued ends with it. A cluster CA change is not a hot rotation
    ([cluster-bus certificates](#cluster-bus-certificates--one-per-node-and-why-that-is-not-negotiable)):
    plan it. During one, the series is the old CA's until it is removed from the bundle.
  - `role` ending in `_crl`: publish a fresh list.
  - It fires on every node at once: they were minted together and will expire together.
    Rotate them one node at a time.
- **If the alert is absent although a certificate is old:** the series is missing, which
  is not the same as healthy. `curl <pod>:8080/metrics | grep mqttd_tls_` shows what is
  exported; a role that should be there and is not is a file whose expiry could not be
  read (the log says so) or a revocation list without a `nextUpdate`.

`curl <pod>:8080/statusz` is the human-readable superset of all of it.

### Alert: Durable session quarantined

**Rule:** `mqttd_sessions_quarantined > 0` (page; the OTel instrument is `sessions_quarantined`) — also in the chart `PrometheusRule` (`deploy/helm/mqttd/templates/prometheusrule.yaml`) when `metrics.prometheusRule.enabled` is true.

**When it fires / what to do:** A durable session this node owns has been unreadable for two minutes of scans (usually `NoQuorum` on its placement group) and is no longer waited for (issue #1049). While it is quarantined, a publish whose only match is a subscription of it the node never read is acked and NOT stored for that session. `/statusz` → `session_quarantine` names the sessions and their errors, and the log's `refusal=` on the recovery warnings says which check refuses the group. Restore the group's replicas (bring back the nodes that hold them; see [Session scans and quarantined sessions](#session-scans-and-quarantined-sessions) and TROUBLESHOOTING); the alert clears when the session reads again (`quarantine lifted`). Keep the data dirs before wiping anything: they are what explains the cause

## Migrating onto mqttd

Day 0, not day 2, but it belongs beside these procedures because it *is* one: converting a
Mosquitto / EMQX / HiveMQ configuration ([`scripts/migrate/`](../scripts/migrate/), every
unmapped setting emitted as a `TODO(migrate)` in the file you are about to deploy) and then
moving live traffic across.

The second part is the one with a trap in it: **mqttd cannot import another broker's session
state.** A moved client loses its offline queue, its subscriptions and any in-flight QoS 2
exchange, and must resubscribe. Retained state *does* cross, by itself, through the bridge.
So cutover is a **dual run** — bridge both brokers, move clients in cohorts, verify, cut,
and roll back by re-widening the bridge rule because the incumbent is still live.

**That retained sync has a hazard, and this page is where you will hit it.** The re-sync runs
in **both** directions on every reconnect, so a retained value deleted on one side while the
bridge is down is **resurrected** from the other: the surviving copy wins, a tombstone is not
idempotent under this scheme, and nothing logs the resurrection. Reproduced on the playbook's
exact `both`/no-remap shape — value crossed to mqttd, bridge stopped, cleared on the incumbent
with `mosquitto_pub -r -n` and confirmed gone, bridge restarted, value **back** on the
incumbent. So when the brownout rows under
[Monitoring for the operator](#monitoring-for-the-operator-and-humans) tell you to prune retained
state during a dual run, **prune with the bridge running and then check both sides** (measured:
gone on both, and still gone after a bridge restart). Full write-up in
[MIGRATION.md](MIGRATION.md#step-3--bridge-them) and [BRIDGE.md](BRIDGE.md).

The converters, the per-broker mapping tables, and that playbook — written against
`mqtt-bridge`'s actual refusals, with its bridge step exercised against a real third-party
broker and every untested step marked — are the
[migration guide](MIGRATION.md). Start with `scripts/migrate/cert-audit.sh`: mqttd refuses a
client certificate without the `clientAuth` extended key usage at the handshake, which
OpenSSL-based brokers tolerated, so a migrating fleet otherwise discovers it by outage.

## Bare-metal equivalents

Same procedures, different transport: rotation = replace the files (the watcher path
is identical) or `kill -HUP`; decommission = `mqttd --decommission --timeout <secs>`
or `kill -USR1` + wait for exit, and it ends with `gen-certs.sh revoke <node>`
([Removing a node for good](#removing-a-node-for-good)); the founder rule applies to
whichever node you bootstrap with empty seeds.

Standing a secured cluster up *outside* Kubernetes in the first place — three nodes
with client TLS, the mutually-authenticated bus, a gossip key, deny-by-default ACLs
and majority-aware readiness, plus how the starter PKI maps to a real CA — is the
[secured three-node tutorial](SECURED-CLUSTER-TUTORIAL.md), built on
[`deploy/compose/`](../deploy/compose/) and CI-exercised by
`scripts/compose-smoke.sh`.
