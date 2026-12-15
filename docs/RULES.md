# Rule engine

**Dated 2026-10-12.** In releases from `v1.2.0`, the first with the rule engine
([ADR 0083](adr/0083-rule-engine.md)). Rules filter, transform and re-route messages as
they pass through the broker. They are written in **EMQX's rule SQL**, with EMQX's
`republish` and `console` actions. A rule written for EMQX's rule engine runs here
unchanged unless it uses one of the constructs listed under
[Differences from EMQX](#differences-from-emqx).

A rule never changes or suppresses the message that triggered it. The original is
delivered exactly as it would have been without the rule; what the rule *produces* is
an additional message.

**New to rules?** [Try it in two minutes](#try-it-in-two-minutes), then take a recipe
from the **[rule cookbook](RULES-COOKBOOK.md)**: twenty-three tested rules files (alerts,
unit conversion, routing, device presence, CSV and binary decoding, MQTT 5 properties,
and seven that remember: silence, duration, change, a quota, distinct counts), each a
file in [`docs/examples/rules/`](examples/rules/) with the messages to publish and the
exact output to expect. [Testing and debugging rules](#testing-and-debugging-rules) and
[Gotchas](#gotchas) cover what goes wrong, and [Watch and edit rules
live](#watch-and-edit-rules-live) shows rules at work over MQTT and changes them through
the admin API. The rest of this page is the reference.

---

## Try it in two minutes

### 1. Get a build that has the rule engine

`v1.2.0` is the first release with the rule engine: its binaries and the
`ghcr.io/mbilling/fss-mqtt-broker:1.2.0` image have it. `v1.1.0` and every earlier
release do not, and neither does a compose file or a Helm release that still pins an
older image tag. Take the binary for your platform from the
[release page](https://github.com/mbilling/fss-mqtt-broker/releases)
([RELEASING.md](../RELEASING.md#verifying-a-release) verifies it) and put it on your
`PATH`, or build from source (Rust ≥ 1.97; the first build takes a few minutes):

```sh
git clone https://github.com/mbilling/fss-mqtt-broker && cd fss-mqtt-broker
cargo build --release -p mqttd
export PATH="$PWD/target/release:$PATH"
mqttd --help | grep -e --rule-test
```

The last command prints a `mqttd --rule-test --sql <statement>` line only in a build
that has the rule engine. A release says `mqttd 1.2.0` or later to `mqttd --version`;
for a build of `main` go by the help line, since such a build reports the version of
the release it was last bumped for.

A release before `v1.2.0` does not know rules, and does not always say so:
`mqttd --check-rules` is an `unrecognised argument`, a `[rules]` table in `mqttd.toml` is
an `unknown config key`, but `MQTTD_RULES_FILE` is ignored without a word. A broker that
runs your rules logs a `rule engine:` line at startup (step 3); no line, no rules.

**For Docker**, use `ghcr.io/mbilling/fss-mqtt-broker:1.2.0` or later wherever this page
says `mqttd:rules`, or build an image from the same checkout. That needs Linux, the musl C
toolchain (`apt install musl-tools` on Debian/Ubuntu) and Python 3.11 or later for the
third-party notices the image carries; it is what `scripts/image-smoke.sh` does:

```sh
TARGET="$(uname -m)-unknown-linux-musl"
rustup target add "$TARGET"
cargo build --release -p mqttd --target "$TARGET"
mkdir -p dist && cp "target/$TARGET/release/mqttd" dist/mqttd
python3 scripts/release/gen-third-party-notices.py --out dist/THIRD-PARTY-NOTICES.txt
docker build -t mqttd:rules .
```

### 2. Write a rules file

Rules live in a TOML file of their own, never in `mqttd.toml`:

```sh
mkdir rules-demo && cd rules-demo
cat > rules.toml <<'EOF'
[rules.high_temp]
description = "Alert on hot sensors"
sql = '''
SELECT payload.temp AS temp, clientid, qos
FROM "sensors/+/data"
WHERE payload.temp > 30
'''
actions = [
  { function = "republish", args = { topic = "alerts/${clientid}", payload = "${.}" } },
]
EOF
```

For every message on `sensors/+/data` whose JSON payload has a `temp` above 30, the rule
builds an output from `temp`, the publisher's `clientid` and the message's `qos`, and
publishes that output as JSON (`${.}`) to `alerts/<clientid>`.

Check it the way the broker will load it:

```sh
mqttd --check-rules rules.toml
```

```text
rules OK: rules.toml: 1 rule(s), 1 enabled, sha256 2f027340235af0b20eafed114c6c36869b05aac8568546125274382b66e892ad
  high_temp (enabled): FROM "sensors/+/data", 1 action(s)
```

### 3. Start mqttd with it

```sh
MQTTD_PLAINTEXT_BIND=127.0.0.1:1883 MQTTD_ALLOW_ANONYMOUS=1 MQTTD_DURABLE_SESSIONS=0 \
  MQTTD_HEALTH_BIND=127.0.0.1:8080 MQTTD_RULES_FILE=rules.toml mqttd
```

That is a plaintext listener on localhost, anonymous clients, sessions kept in memory, the
health and metrics endpoint on port 8080, and the rules file: for trying things out, never
for production (the broker's INSECURE warnings say so). Among the startup lines (log
lines on this page are shown without their timestamps and colours; the broker colours its
log even into a file or a pipe, so add `NO_COLOR=1` to a broker whose saved log you will
`grep` for a value such as `rules=1`):

```text
INFO mqttd: rule engine: rules loaded (ADR 0083) rules=1 enabled=1 digest=2f027340235af0b20eafed114c6c36869b05aac8568546125274382b66e892ad
```

The digest is the file's SHA-256, the one `--check-rules` printed.

**With Docker**, run the image from step 1 in the directory that holds `rules.toml`:

```sh
docker run -d --name mqttd -p 127.0.0.1:1883:1883 -p 127.0.0.1:8080:8080 \
  -v "$PWD":/etc/mqttd/rules:ro \
  -e MQTTD_PLAINTEXT_BIND=0.0.0.0:1883 -e MQTTD_ALLOW_ANONYMOUS=1 -e MQTTD_DURABLE_SESSIONS=0 \
  -e MQTTD_HEALTH_BIND=0.0.0.0:8080 -e MQTTD_RULES_FILE=/etc/mqttd/rules/rules.toml \
  mqttd:rules
docker logs mqttd 2>&1 | grep 'rule engine'
```

Mount the directory, not the file: an editor that saves by writing a new file leaves a
single-file mount showing the old one.

### 4. Publish and watch

You need the Mosquitto clients (`apt install mosquitto-clients`, `brew install mosquitto`).
In a second terminal, watch the alerts:

```sh
mosquitto_sub -h 127.0.0.1 -t 'alerts/#' -v
```

In a third, publish a hot reading and a normal one, as client `kitchen`:

```sh
mosquitto_pub -h 127.0.0.1 -i kitchen -q 1 -t sensors/kitchen/data -m '{"temp": 35}'
mosquitto_pub -h 127.0.0.1 -i kitchen -q 1 -t sensors/kitchen/data -m '{"temp": 20}'
```

The watcher prints exactly one line, for the hot reading:

```text
alerts/kitchen {"temp":35,"clientid":"kitchen","qos":1}
```

Both readings still reach anyone subscribed to `sensors/#`, unchanged; the rule only
adds the alert. The alert goes out at QoS 1 because the rule selects `qos`: a rule that
does not, republishes at QoS 0 ([Gotchas](#gotchas)).

### 5. See that the rule fired

The counters are on `GET /metrics`, which the broker serves only when
`MQTTD_HEALTH_BIND` (or a separate `MQTTD_METRICS_BIND`) is set:

```sh
curl -s http://127.0.0.1:8080/metrics | grep '^mqttd_rule' | sort
```

```text
mqttd_rule_actions_total{rule="high_temp",result="ok"} 1
mqttd_rule_eval_seconds_total{rule="high_temp"} 0.000041
mqttd_rule_evaluations_total{rule="high_temp",result="no_result"} 1
mqttd_rule_evaluations_total{rule="high_temp",result="passed"} 1
mqttd_rules_info{checksum="2f027340235af0b20eafed114c6c36869b05aac8568546125274382b66e892ad"} 1
mqttd_rules_loaded 1
```

`passed` is the 35 (the statement produced an output), `no_result` the 20 (`WHERE` was
false), and `ok` the alert, which the broker accepted and routed. To see each output in the
log instead, add a [`console` action](#console).

### 6. Change it while it runs

Edit the threshold in `rules.toml` (say, `> 25`), then tell the broker to reload:

```sh
kill -HUP "$(pgrep -n -x mqttd)"    # the newest mqttd; Docker: docker kill --signal=HUP mqttd
```

```text
INFO mqttd::reload: rules reloaded (ADR 0083) rules=1 enabled=1 digest=<the new file's SHA-256>
```

The next publish runs the new rule, on connections that were already open too. A broker
started with `MQTTD_CONFIG_WATCH=1` as well checks the file every second and reloads it
without a signal. A file that does not load is rejected, and the running rules stay.
Delete the number after `>` in the `WHERE` and reload again:

```text
WARN mqttd::reload: security reload REJECTED — keeping the running policy trigger="signal" error=rules: rule `high_temp`: expected an expression (line 4, column 1, near `end of statement`)
```

Lines and columns count within the rule's `sql` string, not the file: line 4, column 1
is the end of the statement, just after the newline that closes its `WHERE` line.

Stop the broker with Ctrl-C (or `docker rm -f mqttd`). Every recipe in the
[cookbook](RULES-COOKBOOK.md) runs the same way. To see 24 rules at work on realistic
telemetry from wind turbines, solar inverters, smart meters, heat pumps and a service fleet,
run [`demo/rules/run.sh`](../demo/rules/README.md). To watch them run without end, with
their statistics and trace on `$SYS` and a page in your browser that edits them while they
run, start [`demo/rules-live/up.sh`](../demo/rules-live/README.md).

---

## Contents

- [Try it in two minutes](#try-it-in-two-minutes)
- [Testing and debugging rules](#testing-and-debugging-rules)
- [Watch and edit rules live](#watch-and-edit-rules-live)
- [Gotchas](#gotchas)
- [Security: values the publisher chooses](#security-values-the-publisher-chooses)
- [Where rules run, and why it scales](#where-rules-run-and-why-it-scales)
- [Delivery guarantees: QoS 0, 1 and 2](#delivery-guarantees-qos-0-1-and-2)
- [The rules file](#the-rules-file)
- [SQL](#sql)
- [Fields](#fields)
- [Functions](#functions): [`jq`](#jq) (what it needs from the host, its limits, its cost),
  [your own functions](#your-own-functions-functionsname) as WebAssembly modules, and
  [state](#state-what-a-rule-remembers): what a rule remembers between messages
  ([namespaces](#declaring-a-namespace), [the functions](#the-state-functions),
  [one node or every node](#local-and-eventual-one-node-or-every-node),
  [when a call runs](#when-a-state-call-runs),
  [counting a message once](#counting-a-message-once),
  [expiry events](#when-a-key-expires-eventsstateexpired),
  [bounds and errors](#bounds-and-errors), [what it costs](#what-state-costs),
  [watching it](#watching-and-managing-state))
- [Actions](#actions)
- [Operating rules](#operating-rules)
- [Performance](#performance)
- [Differences from EMQX](#differences-from-emqx)
- [Migrating rules from EMQX](#migrating-rules-from-emqx)

Recipes: [RULES-COOKBOOK.md](RULES-COOKBOOK.md) and [`docs/examples/rules/`](examples/rules/).

---

## Testing and debugging rules

### Check a file: `mqttd --check-rules`

`mqttd --check-rules rules.toml` loads the file exactly as the broker does. It prints a
summary line (the rule count, the enabled count and the file's SHA-256, the value
`mqttd_rules_info{checksum}` will report) and then one line per rule, in the order the
rules run: its id, `enabled` or `disabled`, its `FROM` and its action count. It exits `0`
for a valid file, `1` for an invalid one and `2` for a usage error. An invalid file names
the rule and where its statement broke, counting lines within the `sql` string. The
quickstart's file with the number after `>` deleted:

```text
rules INVALID (rules.toml): rule `high_temp`: expected an expression (line 4, column 1, near `end of statement`)
```

A warning — a [double-quoted string](#gotchas) compared with `=`, a
[`TRUE` or `FALSE` in capitals](#gotchas) read as a value, or a `direct_dispatch` that is
neither a boolean nor a placeholder — goes to stderr and does not fail the check.

With no file argument, `mqttd --check-rules` checks the `rules.file` of the effective
configuration (`--config` and `MQTTD_*`). It loads that configuration first, as the broker
would at boot, so a configuration error is reported instead: with only `MQTTD_RULES_FILE`
set, that is `EPHEMERAL durability REFUSED` until `MQTTD_DATA_DIR` or
`MQTTD_DURABLE_SESSIONS=0` is set too. To check a file on its own, name it.
`mqttd --check-config` does not load the rules file; `mqttd --check-config --preflight`
does.

### Try a statement: `mqttd --rule-test`

`mqttd --rule-test` is EMQX's "SQL test", offline: it runs one statement against a
simulated message and prints each output as one line of JSON.

| Option | Default |
|---|---|
| `--sql '<statement>'` | required |
| `--topic <t>` | `t/1` |
| `--payload <p>` | `{}` |
| `--clientid <c>` | `test-client` |
| `--username <u>` | none, so `username` is `undefined` |
| `--qos <n>` | `0` |
| `--event <e>` | for a `$events` statement, see below |

A statement whose `WHERE` passes:

```console
$ mqttd --rule-test --sql 'SELECT payload.temp AS temp, clientid, qos FROM "sensors/+/data" WHERE payload.temp > 30' --topic sensors/kitchen/data --payload '{"temp": 35}' --clientid kitchen --qos 1
{"temp":35,"clientid":"kitchen","qos":1}
```

One whose `WHERE` does not:

```console
$ mqttd --rule-test --sql 'SELECT payload.temp AS temp, clientid, qos FROM "sensors/+/data" WHERE payload.temp > 30' --topic sensors/kitchen/data --payload '{"temp": 20}'
(no output: the statement's WHERE / INCASE did not match this message)
```

A `FOREACH` prints one line per output:

```console
$ mqttd --rule-test --sql 'FOREACH payload.sensors AS s DO s.id AS id, s.v AS v FROM "t/#"' --payload '{"sensors": [{"id": "a", "v": 1}, {"id": "b", "v": 2}]}'
{"id":"a","v":1}
{"id":"b","v":2}
```

It exits `0` for both kinds of result. It exits `1` with `rule test FAILED: <why>` on
stderr when the statement fails (`payload is not JSON, so payload.<field> is unreadable`,
`cannot compare a number with the string 'hot'`, …) and when the message is one the rule
would never see: `topic "other/kitchen" matches none of the FROM filters
(sensors/+/data)`. It exits `2` on a usage error, such as `--qos 3`.

**Events.** A statement that selects `$events/…` runs against a sample of the event, built
from `--clientid`, `--username`, and for `session/subscribed`, `session/unsubscribed` and
`auth/check_authz_complete`, `--topic` and `--qos`. The rest is fixed: `peername`
`127.0.0.1:52345`, `sockname` `127.0.0.1:1883`, `node` `rule-test`; a connect is MQTT 5
with keepalive 60, clean start, expiry 0 and no properties; a disconnect's `reason` is
`normal`; a CONNACK and an authentication succeed; an authorization is a publish the ACL
file allowed ([Events](#events-from-events)). A message event's sample is a message the
client published just now on `--topic`, at `--qos`, with `--payload`, and — for
`message/delivered`, `message/acked` and `message/delivery_dropped` — was itself the
subscriber of; a dropped one's `reason` is `no_subscribers`, a dropped delivery's
`queue_full` (the values EMQX's SQL test starts from). It names the sample on stderr, as
`(a sample client.connected event)`, and prints the outputs on stdout:

```console
$ mqttd --rule-test --sql 'SELECT clientid, event, proto_ver, keepalive FROM "$events/client/connected"' --clientid sensor-7
{"clientid":"sensor-7","event":"client.connected","proto_ver":5,"keepalive":60}
```

When the statement names more than one event, it runs against the first one named;
`--event` picks another (`client.connected`, `client.disconnected`, `client.connack`,
`client.ping`, `client.check_authn_complete`, `client.check_authz_complete`,
`session.subscribed`, `session.unsubscribed`, `message.delivered`, `message.acked`,
`message.dropped` or `delivery.dropped`, or their topic forms, such as
`client/disconnected` or `message/delivery_dropped`):

```console
$ mqttd --rule-test --sql 'SELECT clientid, event, reason FROM "$events/client/connected", "$events/client/disconnected"' --event client.disconnected --clientid sensor-7
{"clientid":"sensor-7","event":"client.disconnected","reason":"normal"}
```

A statement that selects topics and events runs against a publish unless `--event` is
given. An `--event` the statement's `FROM` does not name exits `1`.

**What `--rule-test` does not do.** It runs the statement only, not the actions: the
rendered topic, `qos`, `retain`, payload template and properties of a republish are not
shown. A simulated publish has no MQTT 5 properties, no retain flag and no peer address,
and there are no options to set them. Every option needs a value that is not empty and
does not start with `-`, so an empty payload, or one such as `-5`, cannot be simulated
(either is a usage error, exit `2`). It does not print the loader's warnings (the
double-quote one in particular): run `--check-rules` on the file for those, and a
[`console` action](#console) on a test broker to see real messages.

### Replay a sequence: `mqttd --rule-test --sequence`

A rule that [keeps state](#state-what-a-rule-remembers) cannot be judged from one
message: "above 30 for five minutes" takes several, at the right times. `--sequence
<file>` replays a list of messages through the statement, in order, on **one store that
starts empty** and on **a clock the sequence drives**, and prints for each step what the
statement output and what the step changed in the store.

The file has one JSON object per line. Blank lines and lines that start with `#` are
skipped.

| Key | |
|---|---|
| `at` | when the step happens, from the start of the sequence: a number of seconds (`1.5`), or text (`"250ms"`, `"90s"`, `"5m"`, `"1h"`, `"2d"`). Never before the step before it |
| `after` | instead of `at`: how long after the step before it. With neither, the step happens when the one before it did |
| `topic`, `payload`, `qos`, `retain`, `clientid`, `username` | the message. A `payload` that is a JSON string is that text; any other JSON value is sent as it is written. What a line leaves out is what `--topic`, `--payload`, `--clientid`, `--username` and `--qos` say, or their defaults |
| `event` | instead of a message, a sample of this event, as `--event` builds it |

A line with no `topic`, no `payload` and no `event` sends nothing: it only moves the
clock. `--sequence -` reads the sequence from standard input. A sequence has at most
10,000 steps and a line at most 1 MiB.

```sh
cat > hot.jsonl <<'EOF'
# a sensor that runs hot for five minutes, cools, and goes quiet
{"at": 0,     "topic": "sensors/s1/data", "clientid": "s1", "payload": {"temp": 31}}
{"at": "2m",  "topic": "sensors/s1/data", "clientid": "s1", "payload": {"temp": 32}}
{"at": "5m",  "topic": "sensors/s1/data", "clientid": "s1", "payload": {"temp": 33}}
{"after": 30, "topic": "sensors/s1/data", "clientid": "s1", "payload": {"temp": 20}}
{"after": 30, "topic": "sensors/s1/data", "clientid": "s1", "payload": {"temp": 35}}
{"at": "2h"}
EOF
```

```console
$ mqttd --rule-test --sql 'SELECT clientid, payload.temp AS temp, kv_held(clientid, payload.temp > 30, 3600) AS hot_for FROM "sensors/+/data" WHERE hot_for >= 300' --sequence hot.jsonl --show-state
#1 +0s sensors/s1/data {"temp": 31}
  (no output)
  state rule:test: + "s1" = 1735689600000 (first, expires +3600s)
#2 +120s sensors/s1/data {"temp": 32}
  (no output)
  state rule:test: ~ "s1" = 1735689600000 (first, expires +3720s)
#3 +300s sensors/s1/data {"temp": 33}
  {"clientid":"s1","temp":33,"hot_for":300}
  state rule:test: ~ "s1" = 1735689600000 (first, expires +3900s)
#4 +330s sensors/s1/data {"temp": 20}
  (no output)
  state rule:test: - "s1"
#5 +360s sensors/s1/data {"temp": 35}
  (no output)
  state rule:test: + "s1" = 1735689960000 (first, expires +3960s)
#6 +7200s (nothing sent)
  state rule:test: - "s1" (expired +3960s)
state at the end (+7200s):
  (empty)
```

Each step is headed by its number, its time on the sequence's clock and what was sent.
Under it are the statement's outputs, as `--rule-test` prints them, or `(no output)`, and
then a line for each key the step changed: `+` a new key, `~` a new value or a new expiry,
`-` a key that is gone, with the key's namespace, its value as `kv_get` reads it, its type
and when it expires. `--show-state` adds what the store holds after the last step. The
replay shows what a single message cannot: the first hot reading is recorded on a message
the `WHERE` turns away (the call is in a `SELECT` field), every reading moves the expiry,
the cool one deletes the key, and the key the last reading made expires an hour later.

**The clock.** A sequence starts at 2025-01-01T00:00:00Z, and a step happens at that time
plus its `at`. `now_timestamp()`, `now_rfc3339()`, a `format_date` without a time,
`timestamp`, `publish_received_at` and every TTL read that clock and never the wall
clock, and a message's `id` counts from 1, so a replay prints the same thing every time
it runs. A key past its expiry reads as absent from that moment, and the first step after
it reports it as `(expired …)`, and raises the key's
[expiry event](#when-a-key-expires-eventsstateexpired) where a rule selects it (below).

**A whole rules file.** Without `--sql`, the sequence runs through the configured rules
file (`rules.file`: `MQTTD_RULES_FILE`, or `--config`), as the broker would run it: every
enabled rule whose `FROM` selects the message, in id order, with its actions, the
namespaces the file declares, and each republished message re-entering the rules.

```sh
cat > stateful.toml <<'EOF'
[state.alerts]
default_ttl = "1h"

[rules.hot_sensor]
state = "alerts"
sql = '''
SELECT clientid, payload.temp AS temp,
       kv_held('hot:' + clientid, payload.temp > 30) AS hot_for
FROM "sensors/+/data"
WHERE hot_for >= 300
'''
actions = [{ function = "republish", args = { topic = "alerts/hot/${clientid}", payload = "${.}" } }]

[rules.alert_count]
state = "alerts"
sql = 'SELECT topic(3) AS sensor, kv_incr(topic) AS alerts FROM "alerts/hot/+"'
actions = [{ function = "console" }]
EOF
```

```console
$ MQTTD_RULES_FILE=stateful.toml mqttd --rule-test --sequence hot.jsonl
#1 +0s sensors/s1/data {"temp": 31}
  hot_sensor: no_result
  state alerts: + "hot:s1" = 1735689600000 (first, expires +3600s)
#2 +120s sensors/s1/data {"temp": 32}
  hot_sensor: no_result
#3 +300s sensors/s1/data {"temp": 33}
  hot_sensor: passed
    republish alerts/hot/s1 qos 0 {"clientid":"s1","temp":33,"hot_for":300}
  > alerts/hot/s1 (republished by hot_sensor)
    alert_count: passed
      console {"sensor":"s1","alerts":1}
  state alerts: + "alerts/hot/s1" = 1 (sum, expires +3900s)
#4 +330s sensors/s1/data {"temp": 20}
  hot_sensor: no_result
  state alerts: - "hot:s1"
#5 +360s sensors/s1/data {"temp": 35}
  hot_sensor: no_result
  state alerts: + "hot:s1" = 1735689960000 (first, expires +3960s)
#6 +7200s (nothing sent)
  state alerts: - "alerts/hot/s1" (expired +3900s)
  state alerts: - "hot:s1" (expired +3960s)
```

Each rule that ran is listed with how its SQL ended (`passed`, `no_result`, or
`FAILED: <why>`) and, under it, what each action rendered: `republish <topic> qos <n>
[retain] <payload>`, `console <output>`, or `action FAILED: <why>`. A line that starts
with `>` is a republished message re-entering the rules, with the rules it ran indented
under it. A message no rule selects prints `(no rule selects it)`.

**When a key expires.** Where the statement, or a rule of the file, selects
[`$events/state/expired`](#when-a-key-expires-eventsstateexpired), the replay raises it for
each key the clock has passed since the step before: in order of expiry, at the key's own
expiry time, and before the step's own message. "No reading for ten minutes":

```sh
cat > silent.toml <<'EOF'
[state.seen]
default_ttl = "10m"

[rules.last_seen]
state = "seen"
sql = 'SELECT kv_set(clientid, payload.temp, 600) AS temp FROM "sensors/+/data"'

[rules.silent]
sql = '''
SELECT key AS sensor, value AS last_temp, expired_at
FROM "$events/state/expired"
WHERE namespace = 'seen'
'''
actions = [{ function = "republish", args = { topic = "alerts/silent/${sensor}", payload = "${.}" } }]
EOF
cat > silent.jsonl <<'EOF'
# two sensors report; s2 stops, s1 goes on until it stops too
{"at": 0,     "topic": "sensors/s1/data", "clientid": "s1", "payload": {"temp": 20}}
{"at": "1m",  "topic": "sensors/s2/data", "clientid": "s2", "payload": {"temp": 21}}
{"at": "8m",  "topic": "sensors/s1/data", "clientid": "s1", "payload": {"temp": 22}}
{"at": "15m", "topic": "sensors/s1/data", "clientid": "s1", "payload": {"temp": 23}}
{"at": "1h"}
EOF
```

```console
$ MQTTD_RULES_FILE=silent.toml mqttd --rule-test --sequence silent.jsonl
#1 +0s sensors/s1/data {"temp": 20}
  last_seen: passed
  state seen: + "s1" = 20 (lww, expires +600s)
#2 +60s sensors/s2/data {"temp": 21}
  last_seen: passed
  state seen: + "s2" = 21 (lww, expires +660s)
#3 +480s sensors/s1/data {"temp": 22}
  last_seen: passed
  state seen: ~ "s1" = 22 (lww, expires +1080s)
#4 +900s sensors/s1/data {"temp": 23}
  event state.expired seen: "s2" at +660s
    silent: passed
      republish alerts/silent/s2 qos 0 {"sensor":"s2","last_temp":21,"expired_at":1735690260000}
  last_seen: passed
  state seen: - "s2" (expired +660s)
  state seen: ~ "s1" = 23 (lww, expires +1500s)
#5 +3600s (nothing sent)
  event state.expired seen: "s1" at +1500s
    silent: passed
      republish alerts/silent/s1 qos 0 {"sensor":"s1","last_temp":23,"expired_at":1735691100000}
  state seen: - "s1" (expired +1500s)
```

An `event state.expired <namespace>: <key> at <time>` line heads what the event's rules
did, and comes before the step's own rules. A rule on the event may write state, and what
it writes may expire within the same step: that is raised too, each at its own time, up to
10,000 events a step. A replay raises the event exactly at the expiry; a broker raises it
up to a second later, and no faster than `rules.state_expiry_per_sec`. Without a rule on
the event a replay only reports the expired keys.

**What a replay is, and is not.**

- It never reads or writes the state a running broker's rules keep: the store is the
  replay's own, under the configured `rules.state_max_bytes`, and is dropped at the end.
- `proc_dict_*` work on one dictionary per `clientid` in the sequence, which stands in for
  one connection of that client. The report does not show the dictionaries.
- It is one node. A namespace that a cluster replicates (`consistency = "eventual"`)
  behaves as `local` in a replay, its keys' expiry events included (the one node is the
  member that raises them), and the report says so in a `note:` line.
- A step that fails does not stop the replay: it prints `FAILED: <why>`, what it wrote
  before failing stays, and the next step runs. The replay then exits `1`, with
  `rule test FAILED: <n> of <m> steps had a rule or an action fail` on stderr. It also
  exits `1` when nothing in the sequence is selected by the statement's `FROM` (or by any
  enabled rule of the file); a single step that is not selected prints `(not selected:
  <why>)` and is no failure. A sequence that cannot be read is a usage error, exit `2`,
  naming the line: `error: hot.jsonl: line 4: …`.
- A test can call the same replay as a library (`mqttd::rule_replay`).
  `crates/mqttd/tests/rules_sequence.rs` has more worked sequences that way: a quota in a
  window, change detection with `kv_changed`, a counter in EMQX's `kv_store_*`.

### Watch a running rule

- **The `console` action** logs each output of its rule at INFO. Add
  `{ function = "console" }` to a rule's `actions` (or make it a rule of its own with
  `SELECT *` to see every field a rule can read):

  ```text
  INFO mqttd::rules: rule console action rule=debug output={"clientid":"dev1","temp":21.5}
  ```

- **The log.** A rule whose statement fails (a payload that is not JSON, a type error, a
  limit) or whose action fails (a rendered topic with a wildcard, a per-message limit, a
  refusal by the broker) logs one WARN per rule per 10 s, with the
  error. That rule's further failures in the window are logged at DEBUG
  (`RUST_LOG=info,mqttd::rules=debug` shows each one); another rule's failure gets its own
  WARN:

  ```text
  WARN mqttd::rules: rule SQL failed (counted in mqttd_rule_evaluations_total{result="failed"}; this rule's further failures within 10s are logged at debug) rule=sqlfail error=payload is not JSON, so payload.<field> is unreadable (invalid JSON: expected ident at line 1 column 2)
  WARN mqttd::rules: rule action failed (counted in mqttd_rule_actions_total{result="failed"}; this rule's further failures within 10s are logged at debug) rule=route error=rendered topic "out/a+b" is not a valid topic name (empty, too long, or containing + # or NUL)
  ```

  A reload logs `rules reloaded (ADR 0083) rules=<n> enabled=<n> digest=<sha256>`, or
  `security reload REJECTED — keeping the running policy … error=rules: …`.

  The log goes to stdout, with colour codes around each field name even in a file, a
  pipe, `docker logs` or the journal. Searching for message text (`grep 'rules loaded'`)
  works either way; searching for a field (`grep 'rules=1'`) finds nothing unless the
  broker runs with `NO_COLOR=1`.

- **Metrics**, on `GET /metrics` at `MQTTD_HEALTH_BIND` (or `MQTTD_METRICS_BIND`):

  | Series | Meaning |
  |---|---|
  | `mqttd_rule_evaluations_total{rule,result}` | `passed`: the statement produced output and the actions ran. `no_result`: `FROM` matched, but `WHERE` was false or a `FOREACH` produced nothing. `failed`: the statement raised an error. A rule with no series has never matched a message. |
  | `mqttd_rule_actions_total{rule,result}` | `ok`: a console line logged, or a republish the broker accepted and routed. `failed`: see [Operating rules](#operating-rules). |
  | `mqttd_rule_recursive_republish_total{rule,guard}` | `republish` actions not run because their message would loop: `same_rule`, the message is one the rule republished itself (EMQX's `recursive_republish_detected`; counted `ok` in `mqttd_rule_actions_total`, as EMQX counts it); `depth`, it is 32 republishes from its original (counted `failed`). See [Republished messages](#republished-messages). |
  | `mqttd_rule_eval_seconds_total{rule}` | Time spent evaluating the rule, summed over every live evaluation: its statement plus rendering its actions, not routing what it republishes. Dry runs (`POST /admin/v1/rules/test`) are not counted. Divided by the evaluations it is the rule's cost per message, below. |
  | `mqttd_rule_function_calls_total{function}` | Calls of [`jq`](#jq), the function that runs in the sandbox. |
  | `mqttd_rule_function_errors_total{function,kind}` | Those that failed, by kind: `compile`, `parse`, `process`, `timeout`, `system` (EMQX's error tags); `memory`, `output`, `stack`, `compile_timeout` (a limit of the sandbox); `trap`; `argument` (a program that is not a string, a bad timeout); `decode` (an output that is not JSON a rule can hold). Each is also a `failed` evaluation of its rule. |
  | `mqttd_rule_function_seconds_total{function}` | Time spent in those calls; part of the rule's `mqttd_rule_eval_seconds_total`. |
  | `mqttd_rule_module_instances{module}`, `mqttd_rule_module_memory_bytes{module}`, `mqttd_rule_module_instances_replaced_total{module}` | The sandbox instances `jq` holds, their memory, and how many were given up after a call stopped at a limit. As of the last call. |
  | `mqttd_rule_state_keys{namespace}`, `mqttd_rule_state_bytes{namespace}` | What a [state](#state-what-a-rule-remembers) namespace holds: its keys, and the bytes its bounds count. `namespace` is a name the rules file declares, `kv_store`, or `rule:<id>`; never a key. |
  | `mqttd_rule_state_ops_total{namespace,op,result}` | State calls that reached the store, by operation (`get`, `set`, `set_once`, `incr`, `max`, `min`, `add`, `del`, `ttl`, `held`, `changed`, `hll_add`, `hll_count`; `kv_store_put`, `kv_store_get` and `kv_store_del` count as `set`, `get` and `del`) and result: `ok`, or why the store refused it (`namespace_full`, `store_full`, `brownout`, `wrong_type`, `refused`). A refused call is also a `failed` evaluation of its rule. A call refused for its arguments (a key too long, a bad TTL, the message's budget) is a `failed` evaluation only. |
  | `mqttd_rule_state_expired_total{namespace}`, `mqttd_rule_state_expiry_backlog{namespace}` | Keys removed because their expiry had passed, and keys past their expiry that are still held (they read as absent). |
  | `mqttd_rule_state_replication_pending{namespace}`, `mqttd_rule_state_replication_lag_seconds{namespace}`, `mqttd_rule_state_replication_refused_total{namespace,reason}` | For a namespace every node of a cluster holds (`consistency = "eventual"`): the changed keys the peer link furthest behind has yet to send, how long it has had something to send, and what peers sent that this node did not take, by reason ([Watching and managing state](#watching-and-managing-state)). |
  | `mqttd_rule_state_dictionary_bytes`, `mqttd_rule_state_dictionary_refused_total` | What the connections' `proc_dict_*` dictionaries hold together, and puts refused room (`store_full`, `brownout`). |
  | `mqttd_rules_loaded` | Enabled rules loaded on this node. |
  | `mqttd_rules_info{checksum}` | The loaded file's SHA-256, at 1. A checksum replaced by a reload stays exported at 0. |

- **Over MQTT, and through the admin API.** Each rule's counts, rates and last error on
  `$SYS`, a trace of what a rule made of each message, and the rules with their counts
  through `mqttd --admin rules`: [Watch and edit rules live](#watch-and-edit-rules-live).

- **Alerts.** One for statements that fail, one for actions that fail; a rule whose every
  republish fails passes every evaluation, so the first alone never fires for it:

  ```promql
  sum by (rule) (rate(mqttd_rule_evaluations_total{result="failed"}[5m])) > 0
  sum by (rule) (rate(mqttd_rule_actions_total{result="failed"}[5m])) > 0
  ```

- **Cost per rule.** The average time a rule takes per message, in microseconds, over
  five minutes (the same figure `$SYS` carries as `eval_us_avg`):

  ```promql
  1e6 * sum by (rule) (rate(mqttd_rule_eval_seconds_total[5m]))
      / sum by (rule) (rate(mqttd_rule_evaluations_total[5m]))
  ```

### My rule does not fire

Work down the list; each step rules out one cause.

1. **Is the file loaded?** The startup log says `rule engine: rules loaded … rules=<n>`
   (no such line: the binary has no rule engine, step 1, or `MQTTD_RULES_FILE` is unset),
   `mqttd_rules_loaded` counts the enabled rules, and `mqttd_rules_info{checksum}` equals
   the `sha256` that `mqttd --check-rules <file>` prints. After an edit: was there a
   `SIGHUP` (or `MQTTD_CONFIG_WATCH`), and did the log say `rules reloaded`, or
   `security reload REJECTED`? To `grep` a saved log for `rules=` or `digest=`, run the
   broker with `NO_COLOR=1` ([the log](#watch-a-running-rule)).
2. **Is the rule enabled?** `mqttd --check-rules` lists it as `(enabled)`.
3. **Does `FROM` match the topic?** `mqttd --rule-test --sql '…' --topic <the topic>` says
   `matches none of the FROM filters` if it does not. A filter that starts with `#` or
   `+` does not match a topic that starts with `$`, and a `FROM` on `$SYS/…` matches
   nothing but a Mosquitto bridge's `$SYS/broker/connection/<id>/state` (the loader warns
   about one that cannot match even that). The filter is in double quotes:
   `FROM "sensors/#"`.
4. **Was the publish accepted?** Rules run only on publishes the ACL accepts. An MQTT 5
   publisher is told `0x87`; an MQTT 3.1.1 one is not, and the denial is in the audit log.
5. **What does `mqttd_rule_evaluations_total{rule="<id>"}` say?**
   - No series at all: no message reached the rule (steps 1 to 4).
   - `no_result`: `WHERE` was false. Look for a [double-quoted string](#gotchas)
     (`WHERE name = "sensor_1"` compares two fields) and for a comparison across types.
     Try the statement with a real payload in `--rule-test`.
   - `failed`: the WARN line names the error, typically a payload that is not JSON.
6. **The rule passes, but nothing arrives.**
   - `mqttd_rule_actions_total{result="failed"}` with a WARN: the topic rendered with a
     wildcard or empty, `${.}` met binary data, or the broker refused the message.
   - `ok`: the message was routed. Subscribe to `#` to see the topic it really went to: a
     placeholder for a field the statement did not select renders as `undefined`
     (`alerts/undefined`). Check the subscriber's filter and ACL, and whether it was
     connected: a session that does not persist (MQTT 5 Session Expiry 0, or a v3.1.1
     clean session) gets nothing published while it is away. A persistent one has the
     message queued, QoS 0 included, up to `limits.max_queued_messages`, and gets it when
     it reconnects.
7. **It should fire on a republished message.** It does, unless the action that
   published the message set `direct_dispatch = true`. Its fields are not the
   original's: `clientid` is the id of the rule that republished it and `username` is
   `undefined` ([Republished messages](#republished-messages)), so a `WHERE` on either
   no longer matches. A rule's own output runs the rule again, with its `republish`
   actions skipped.
8. **It keeps state and decides wrongly.** Replay the messages, with their times,
   through [`mqttd --rule-test --sequence`](#replay-a-sequence-mqttd---rule-test---sequence):
   it prints what each step changed in the store. A rule that fails with a reason such
   as `namespace_full` or `wrong_type`: [Bounds and errors](#bounds-and-errors).

---

## Watch and edit rules live

Three things, each off until you turn it on
([ADR 0084](adr/0084-watching-and-editing-rules-live.md)):

- **statistics on `$SYS`**: every rule's counts, rates and last error, published by each
  node every few seconds, for any MQTT client the ACL lets subscribe;
- **a trace on `$SYS`**: what a rule made of a message — the message, the result, what each
  action rendered — rate-limited, for the subscribers you grant it to;
- **the rules on the admin API**: read them with their counts, check a candidate, try one
  against a message (actions included, which `--rule-test` does not render) and, for the
  subjects you name, write the rules file.

The [live demo](#the-live-demo) puts all three together.

| Key | Environment | Default | |
|---|---|---|---|
| `rules.sys_interval_secs` | `MQTTD_RULES_SYS_INTERVAL` | `0`, off | Publish the statistics every this many seconds, 1 to 3600. |
| `rules.trace` | `MQTTD_RULES_TRACE` | `false` | Publish the trace. |
| `rules.trace_rate` | `MQTTD_RULES_TRACE_RATE` | `20` | At most this many passed or failed records per rule per second, and as many again for `no_result`; 1 to 1000. |
| `rules.admin_writers` | `MQTTD_RULES_ADMIN_WRITERS` (`;`-separated) | empty, no writes | Admin certificate subjects, written as in `admin.operators`, that may write the rules file. They need the operator role too. |

All four are live: an applied reload changes them, and a rejected one leaves them as they were.
With the statistics or the trace on, `node.id` must be a single topic level (no `/`, `+`,
`#`), or the configuration is refused. `admin_writers` needs the admin listener.

### Statistics on `$SYS`

```toml
[rules]
file = "/etc/mqttd/rules/rules.toml"
sys_interval_secs = 10
```

Every 10 seconds each node publishes a summary on `$SYS/brokers/<node>/rules` and one
message per rule, enabled or not, on `$SYS/brokers/<node>/rules/<id>`. Subscribe to the
`$SYS` filter by name: a filter that starts with `#` or `+` never matches a `$`-topic, so
`#` alone shows none of it.

```sh
mosquitto_sub -h 127.0.0.1 -t '$SYS/brokers/+/rules/#' -v
```

The quickstart's `high_temp` rule at the first tick after the two readings, with
`sys_interval_secs = 10` (one line, wrapped here). Keys arrive in alphabetical order, and
`def` is per broker process, so yours differs:

```json
{"at":"2026-10-08T14:37:30.897Z",
 "counts":{"actions_failed":0,"actions_ok":1,"eval_ns":41208,"eval_us_avg":20.604,"failed":0,
           "matched":2,"no_result":1,"passed":1},
 "def":"25bb28ee8d743603","enabled":true,"last_active_at":"2026-10-08T14:37:30.897Z",
 "last_error":null,"node":"node-local",
 "rates":{"actions_failed":0.0,"actions_ok":0.1,"eval_us_avg":20.604,"failed":0.0,"matched":0.2,
          "no_result":0.1,"passed":0.1},
 "rule":"high_temp"}
```

| Field | Meaning |
|---|---|
| `counts.passed`, `.no_result`, `.failed` | `mqttd_rule_evaluations_total{rule,result}` for this rule |
| `counts.actions_ok`, `.actions_failed` | `mqttd_rule_actions_total{rule,result}` (`ok`, `failed`) for this rule |
| `counts.matched` | `passed + no_result + failed`: the messages and events the rule's `FROM` selected (EMQX's `matched`) |
| `counts.eval_ns` | `mqttd_rule_eval_seconds_total{rule}` in nanoseconds: the time spent evaluating the rule since the broker started, its statement plus rendering its actions (not routing what it republishes; dry runs not counted) |
| `counts.eval_us_avg` | `eval_ns` per evaluation (`matched`), in microseconds to the nanosecond: the rule's average cost per message since the broker started; 0 before it runs |
| `rates` | the counts, per second over the time measured since the previous tick, rounded to 0.001; 0 at a rule's first tick |
| `rates.eval_us_avg` | not a rate: the average cost per evaluation over this tick's evaluations, in microseconds; 0 when the rule did not run in it. What to watch when a change to the rule, or to the traffic, changes what it costs |
| `last_active_at` | the tick at which `matched` was last seen to grow; `null` until the statistics see the rule run. Runs before they were turned on, or while they were off, are not seen. A rule deleted and added back keeps the time they last saw it run until it runs again |
| `last_error` | `null`, or the latest failure's `at` and `kind`: `sql` (the statement failed), `action` (an action could not render, a republish into `$SYS` included) or `delivery` (derived messages were refused or not routed: `actions_failed` grew). Never the error's text, which can quote a payload: that is in the trace (a failed statement's `error`, a failed action's output) and in an operator's `GET /admin/v1/rules` |
| `def` | 16 hex digits of a hash of the rule's SQL, actions and `enable`, keyed with a random key each broker process draws: it changes when the rule does and at a restart, and it cannot be used to test a guess at the rule's text |

The counts are the Prometheus counters, read without creating a series: cumulative since
the broker started, keyed by rule id, and per node. A rule that never matched shows zeros,
an edited rule keeps its id's counts, and a removed rule stops being published. The last
error of a rule that a reload removed or changed is dropped at the next tick.

The summary, from a broker with the trace on at a rate of 5, after two `SIGHUP`s in a row
that refused the same broken rules file:

```json
{"at":"2026-10-08T14:38:00.900Z",
 "digest":"2f027340235af0b20eafed114c6c36869b05aac8568546125274382b66e892ad",
 "enabled":1,"interval_secs":10,"node":"node-local",
 "reload":{"applied":false,"at":"2026-10-08T14:37:59.562Z","error_kind":"rules","repeats":1,"trigger":"signal"},
 "rules":1,"started_at":"2026-10-08T14:37:20.839Z","stats_dropped":0,"trace":true,
 "trace_dropped":0,"trace_rate":5}
```

- `digest` is the running rules file's SHA-256, the value `--check-rules` prints and
  `mqttd_rules_info{checksum}` exports. Compare it with `sha256sum rules.toml` to confirm
  that an edit is running.
- `reload` is the last reload attempt since the broker started (`null` before the first):
  its trigger (`signal`, `watch`, `admin`, `admin-rules`), whether it applied, and for a
  rejected one the kind of error: the component that refused it (`rules`, `config`, `tls`,
  `admin tls`, `peer tls`, `client crl`, `gossip crl`, `gossip signer`), or `policy` for
  an ACL or authenticator error, never the text, which can quote a configuration line.
  `repeats` counts the rejected attempts in a row that failed the same way (the same
  trigger and error), such as the file watcher retrying a broken file every poll; an
  applied reload has 0. The full error is in the log, and in `GET /admin/v1/rules` for an
  operator.
- `trace_dropped` and `stats_dropped` count trace records and statistics ticks dropped for
  lack of room (below).

`$SYS` never carries a rule's SQL, description or actions, a file path, or an error's
text. A rules file can hold a secret, such as the salt of a pseudonym, and the `digest`
above is the file's plain SHA-256, which `/statusz` and `mqttd_rules_info` publish too:
whoever knows the rest of the file can test guesses of the secret against it offline.
Make a secret in a rules file long and random (`openssl rand -hex 16`), never a name or a
date.

Every message is QoS 0, never retained, and live only: it reaches the subscribers
connected when it is published, and is never queued for a persistent session or a shared
subscription's member that is offline, here or on a node it is forwarded to. A new
subscriber sees the next tick. Each also carries a Message Expiry Interval of two
intervals, 10 s at least, so a copy that still waits somewhere (an older node queues one
during a rolling upgrade) expires. Each takes ingress credit from the node's pool, like a
peer's QoS 0 forward, summary first: when the pool is short, the rest of the tick is
skipped (the summary, sent first, may go out alone) and counted in `stats_dropped`, so the
statistics yield to clients under load. They count in
`mqttd_publish_received_total{qos="0"}` and `mqttd_deliver_latency_seconds` like any
publish.

### The trace

```toml
[rules]
file = "/etc/mqttd/rules/rules.toml"
trace = true
trace_rate = 5
```

Each node then publishes, on `$SYS/brokers/<node>/trace/rules/<id>`, a record of what the
rule did with a message: up to `trace_rate` records per rule per second, and as many
`no_result` ones. The quickstart's hot reading (one line, wrapped here; keys arrive in
alphabetical order):

```sh
mosquitto_sub -h 127.0.0.1 -t '$SYS/brokers/+/trace/rules/high_temp' -v
```

```json
{"at":"2026-10-08T14:37:26.154Z","error":null,"node":"node-local",
 "outputs":[{"action":"republish","payload":"{\"temp\":35,\"clientid\":\"kitchen\",\"qos\":1}",
 "payload_bytes":40,"payload_encoding":"utf8","qos":1,"retain":false,"topic":"alerts/kitchen","truncated":false}],
 "outputs_omitted":0,"result":"passed","rule":"high_temp",
 "trigger":{"clientid":"kitchen","payload":"{\"temp\": 35}","payload_bytes":12,"payload_encoding":"utf8",
 "qos":1,"retain":false,"topic":"sensors/kitchen/data","truncated":false,"type":"publish","username":null}}
```

- **`trigger`** is a `publish` (topic, QoS, retain flag, client id, username, payload), a
  `will` (the same, for a Will the broker published) or an `event` (`event`, client id,
  username). A payload is its first 1 KiB, as text (`utf8`) or, when it is not UTF-8, as
  `base64`; `payload_bytes` is its full length and `truncated` says whether it was cut.
  Topics, client ids and usernames are cut at 256 bytes.
- **`result`** is `passed`, `no_result` or `failed`, with `error` for a failure.
- **`outputs`** are what the rule's actions rendered, one per action and output row: a
  `republish` (topic, QoS, retain flag, payload as above), a `console`, whose `output` is
  the selected fields as a JSON object, the text the rule rendered (every digit of an
  integer past 64 bits, the keys in the statement's order; a dry run's
  `POST /admin/v1/rules/test` answers the same), or past 1 KiB the first 1 KiB as text with
  `"output_bytes": <full length>, "truncated": true`, or an action that could not render
  (`{"action_index": 0, "error": "…"}`). At most 16; the rest are counted in
  `outputs_omitted`. They are what was rendered, not what was delivered: a derived message
  the broker then refused shows in the counts, not here.

The trace is bounded: `trace_rate` records per rule per second, with `no_result` records on
a window of their own so a rule whose `WHERE` rarely passes still shows its passes (so up
to twice `trace_rate` in all); at most max(`trace_rate`, 200) records per second for the
node; a queue of 1,024 records and 4 MiB; and node-pool credit for each publish. What does
not fit is dropped and counted in the summary's `trace_dropped`. Records still queued when
the trace is turned off are discarded, uncounted. A record is QoS 0, never retained and
live only, like the statistics, with a Message Expiry Interval of 10 s. With the trace off,
the cost is one atomic load per evaluation.

**The trace discloses data.** A subscriber to a rule's trace topic reads every message
that rule's `FROM` matches, with the publishers' client ids and usernames, whatever its
own ACL says about those topics. The trace has its own subtree for that reason:
`$SYS/brokers/+/rules/#` does not cover it, and `$SYS/#` does. Grant it per rule, to whom
you mean to ([HARDENING.md](HARDENING.md)). Turning it on logs a WARN (`rule trace is ON:
…`). With no ACL file, or an ACL whose default is `allow`, it also logs an `INSECURE:`
line, when the trace turns on and again if the reason changes while it is on; a reload that
changes neither does not repeat it. Keep it off in production.

### Through the admin API

With the admin listener on ([ADMIN-API.md](ADMIN-API.md#rules)), the rules have endpoints
and `mqttd --admin` verbs ([ADMIN-CLI.md](ADMIN-CLI.md#rules-rules-source-rules-apply-rule-delete)):

| Verb | Endpoint | Role | Does |
|---|---|---|---|
| `rules` | `GET /admin/v1/rules` | viewer | The running rules with their counts, last activity and last error, the running digest and the one on disk, the load warnings and the last reload. A viewer sees no SQL, actions, load warnings or error text. |
| `rules-source` | `GET /admin/v1/rules/source` | operator | The rules file as it is on disk, verbatim (`> rules.toml` saves it). |
| — | `POST /admin/v1/rules/check` | operator | Loads a candidate file, or one rule spliced into the file on disk, as the broker would. Writes nothing. |
| — | `POST /admin/v1/rules/test` | operator | Runs a message through the running rules, a candidate file or one rule (even a disabled one) and returns each rule's result and rendered actions, as the trace shows them. Changes nothing: no counter, no last error, no trace, no log line. |
| `rules-apply <file>` | `PUT /admin/v1/rules` | operator and writer | Replaces the rules file. `if_match` is required: the digest of the file you edited, or `*`. |
| — | `PUT /admin/v1/rule?id=<id>` | operator and writer | Inserts or updates one rule, keeping the rest of the file, comments included. |
| `rule-delete <id>` | `DELETE /admin/v1/rule?id=<id>` | operator and writer | Removes one rule. |

A write needs the operator role **and** a subject in `admin_writers`; with the list empty,
the default, nothing can write. A write starts from the file on disk, refuses a file that
does not load before anything is written, and replaces the file atomically: a temporary
file in the same directory with the old file's mode and group, the old file kept as
`<file>.prev`, then a rename. When the broker cannot keep the group, the new file loses the
group bits rather than carry them to another group, and a file the API creates is `0600`.
Then the ordinary reload runs (trigger `admin-rules`), and the answer gives the digest that
is running after it. The next publish runs the new rules, as after a `SIGHUP`. Every write
that changes the file is audited (`rules.write`); one that sends the file as it is writes
nothing. Writes run one at a time on a node, so two that name the same `if_match` cannot
both win.

```sh
mqttd --admin rules-source > rules.toml           # the file as it is on disk
digest=$(sha256sum rules.toml | cut -d' ' -f1)    # the version you are editing
vi rules.toml
mqttd --admin rules-apply rules.toml --if_match "$digest"
```

If someone changed the file in between, the write is refused (`412 digest-mismatch`) and
nothing is lost: fetch it again. Writes are per node; apply them to each node, and
`summary.same_rules` in `mqttd --admin cluster --json` says whether every node runs the
same file.

The broker must be able to write the rules file's directory. None of the layouts in
[Shipping the rules file](#shipping-the-rules-file) allows that: the systemd file is
root's, the Compose mount is read-only, and a Kubernetes ConfigMap is read-only and would
overwrite a write on its next sync. A writable rules file belongs in a directory of its own,
owned by the broker user, holding nothing else.

### The live demo

[`demo/rules-live`](../demo/rules-live/README.md) runs it all with Docker Compose: a broker
with [the demo's rules](../demo/rules/README.md), statistics every 2 s and the trace on, a
simulator per domain publishing power-plant, home and car telemetry without end, and a
page at `http://localhost:8070` that shows the rules, their counts and traces as they run,
and edits, checks, tests and applies them through the admin API. Every port is on
127.0.0.1. Its broker is anonymous with no ACL, and its editor is an operator without a
login: a demo, never a deployment.

```sh
demo/rules-live/up.sh
mosquitto_sub -h 127.0.0.1 -t '$SYS/brokers/+/rules' -v
```

---

## Gotchas

- **Rules go in their own file, not in `mqttd.toml`.** The configuration's `[rules]`
  table takes `file` and the four settings of
  [Watch and edit rules live](#watch-and-edit-rules-live) (`sys_interval_secs`, `trace`,
  `trace_rate`, `admin_writers`), never a rule. A `[rules.<id>]` table in `mqttd.toml`
  refuses the boot as an unknown key, with a hint saying where rules go; a misspelt
  setting is an unknown key like any other. Do not set
  `config_unknown_keys = "warn"` to get past it: the broker would then boot and ignore the
  rule.
- **Write the SQL in a TOML multi-line literal string, `'''…'''`.** SQL writes a quote
  inside a string literal as `''`, and in a single-quoted TOML string (`sql = '…'`) that
  ends the TOML string, so the file does not parse. Inside `'''…'''` it is safe:

  ```toml
  sql = '''
  SELECT payload FROM "t" WHERE payload = 'go' OR payload = 'it''s'
  '''
  ```

- **Double-quoted strings are field names.** `WHERE payload.name = "sensor_1"` compares
  `payload.name` with a field called `sensor_1`, which does not exist, as in EMQX. A
  message that has no `name` therefore matches (`undefined` equals `undefined`). Write
  `'sensor_1'`. `--check-rules` warns about this; `--rule-test` does not:

  ```console
  $ mqttd --rule-test --sql 'SELECT payload.name AS name FROM "t/#" WHERE payload.name = "sensor_1"' --payload '{"other": 1}'
  {"name":"undefined"}
  ```

- **`TRUE` and `FALSE` in capitals are field names. Write `true` and `false`.** Only the
  two lower-case words are the booleans, as in EMQX. Any other spelling (`TRUE`, `True`,
  `FALSE`) is a name like `payload`: a field no message has, so `undefined`.
  `WHERE payload.ok = TRUE` is therefore false for `{"ok": true}` and **true for a
  message without `ok`** (`undefined` equals `undefined`), and `SELECT TRUE AS on` gives
  `undefined`. `--check-rules`, a load and a reload warn about each such word
  (``rule `r`: `TRUE` is a field name here, as in EMQX; write `true` for the boolean``);
  `--rule-test` does not:

  ```console
  $ mqttd --rule-test --sql 'SELECT payload.ok AS ok FROM "t/#" WHERE payload.ok = TRUE' --payload '{"other": 1}'
  {"ok":"undefined"}
  ```

  **Upgrading from a build of `main` older than `v1.2.0`.** No release did this: until
  2026-10-11 a build of `main` read these
  words as the booleans in any case, which EMQX never did. A rules file written for such
  a build that holds one changes its result without failing: run `mqttd --check-rules`
  on it, and put each word it names in lower case. A rule moved from EMQX means here what
  it meant there, and the converter carries it as it is.

- **Not selecting `qos` republishes at QoS 0.** A republish's `qos` defaults to `${qos}`,
  and every placeholder reads the rule's **output**, not the message. A rule that does
  not select `qos` (or `*`) therefore republishes a QoS 2 message at QoS 0. Select `qos`,
  or set `qos = 1` on the action. `retain` works the same way: select
  `flags.retain AS retain` to keep a retained message retained.
- **Placeholders read the output, and a missing value renders as `undefined`.** `${topic}`
  in a rule that did not select `topic` renders `undefined`, in a topic, a payload template
  or a property. Inside `${.}` a missing value becomes the string `"undefined"`. There is
  no `null` literal: `SELECT null AS x` gives `{"x":"undefined"}`; `coalesce(payload.x, 0)`
  gives a default.
- **Every alias is in the output.** `SELECT split(payload, ',') AS f, nth(1, f) AS first`
  puts `f` in `${.}` beside `first`. Nest the call instead
  (`nth(1, split(payload, ',')) AS first`), or write the payload template yourself.
- **An event rule's republish needs a `payload`.** The default payload is `${payload}`,
  and events have no payload, so the body is the text `undefined`. Use
  `payload = "${.}"` (or your own template).
- **`payload = ""` is not an empty payload.** As in EMQX, an empty template means the
  whole output as JSON, like `${.}`. To publish an empty payload, which is how a retained
  message is deleted, select an empty string and use it as the template:

  ```toml
  [rules.clear_state]
  sql = '''SELECT topic(2) AS device, '' AS empty FROM "devices/+/decommission"'''
  actions = [
    { function = "republish", args = { topic = "state/${device}", qos = 1, retain = true, payload = "${empty}" } },
  ]
  ```

  The cookbook's [recipe 12](RULES-COOKBOOK.md#12-keep-the-last-known-state-and-clear-it)
  keeps the state this clears.
- **`SELECT *` with a `${.}` payload fails on binary data.** `SELECT *` includes the raw
  `payload` and `pub_props`, with any `Correlation-Data`. A publish whose payload or
  Correlation-Data is not UTF-8 cannot be encoded as JSON, so that republish fails (it is
  counted and logged). Select the fields you need, or `base64_encode(payload)`.
- **Comparisons across types follow EMQX.** A missing field (`undefined`) compares false
  with anything, except that two `undefined`s are equal. A number against a string
  converts the string (`'40' > 30` is true; a non-numeric string fails the rule). A
  boolean or `null` against a string compares their text (`payload.on = 'true'` is true
  for `{"on": true}`). Anything else uses Erlang's term order: number < `false` < `null`
  < `true` < object < array < string. So `payload.temp > 30` is **true** for
  `{"temp": null}`, `{"temp": true}` and `{"temp": [1]}`. Guard with `is_num`:

  ```console
  $ mqttd --rule-test --sql 'SELECT payload.temp AS temp FROM "t/#" WHERE payload.temp > 30' --payload '{"temp": null}'
  {"temp":null}
  ```

  `WHERE is_num(payload.temp) AND payload.temp > 30` gives no output for it.
- **JSON `null` is a value, not `undefined`.** For `{"x": null}`, `is_null(payload.x)` is
  false and `is_not_null(payload.x)` is true; they test for a missing field.
  `is_null_var` and `is_not_null_var` treat `null` as missing too.
- **Numbers are Erlang's, as in EMQX.** An integer has no fixed width:
  `{"id": 12345678901234567890}` stays `12345678901234567890` in `${.}` and `${id}`, and
  `9223372036854775807 + 1` is `9223372036854775808` (mqttd's one bound: 8192 bits, about
  2,466 digits). An integer meets a float by exact value: `9007199254740993 >
  9007199254740992.0` is true. JSON writes a float in its shortest form, scientific where
  that is shorter (`1.0e20`, `1.0e-5`, `3.14e4`); text (`str`, `${x}`, `'a' + x`) writes
  it with up to ten decimals (`str(1.0e-11)` is `0.0`) and keeps `-0.0`'s sign. A string
  is a number only in Erlang's own syntax: `'5'`, `'-5'`, `'5.0'`, `'1.5e3'`, but not
  `' 5'`, `'1e3'` or `'.5'` (`int(' 12')` and `5 = ' 5'` fail the rule).
- **`topic(n)` counts from 1:** `topic(2)` of `home/kitchen/temp` is `kitchen`, and
  `topic(0)` fails the rule. Indexes (`payload.list[1]`) and `nth` count from 1 too, but
  `substr` counts from 0. More function traps are under [Functions](#functions).
- **Rules chain.** A message a rule republishes is a new message, and every rule whose
  `FROM` matches it runs on it, the rule that published it included (only that rule's
  `republish` actions are skipped). Its `clientid` is the id of the rule that
  republished it, not the device's. See [Republished messages](#republished-messages),
  and, for a rule that keeps state, [When a state call runs](#when-a-state-call-runs).
- **A state call in `SELECT` runs for every message the `FROM` selects**, whatever the
  `WHERE` says: `SELECT kv_incr('n') … WHERE payload.ok = true` counts every message. To
  write only on a match, put the condition first: `WHERE payload.ok = true AND
  kv_incr('n') > 5` ([When a state call runs](#when-a-state-call-runs)).
- **A resent QoS 1 publish is counted again**, unless `kv_incr` is given an
  [idempotency key](#counting-a-message-once).
- **`$SYS` is the broker's.** A republish that renders a `$SYS` topic fails its action,
  and a `FROM` on `$SYS/…` never matches: clients cannot publish there, and the broker's
  own `$SYS` messages never run rules. `--check-rules` warns about a republish whose fixed
  start is already reserved (`$SYS/brokers/${x}`) and about a `FROM` that can match only
  reserved topics (`FROM "$SYS/brokers/#"`; `FROM "$SYS/#"` can match a bridge's state, so
  it is not warned about). The one exception
  is a Mosquitto bridge's `$SYS/broker/connection/<id>/state`, which clients may publish
  to, as in Mosquitto.

---

## Security: values the publisher chooses

What a rule republishes is not checked against the publisher's ACL
([Authorization](#delivery-guarantees-qos-0-1-and-2)). A topic template filled from the
message therefore lets the publisher choose where the derived message goes:

- `topic = "devices/${device}"` with `device` selected from the payload: a payload with
  `"device": "x/../admin/cmd"` publishes on `devices/x/../admin/cmd`, and one with no
  `device` on `devices/undefined`. A template that is all placeholders, such as
  `${target}`, can reach any topic except `$SYS/…`, which is reserved for the broker: a
  republish that renders one fails its action
  (`republish topic is reserved for the broker: $SYS/…`). A Mosquitto bridge's
  `$SYS/broker/connection/<id>/state` is not reserved, so such a template can reach it.
- The client id and the username are chosen by the client too, unless mTLS or the ACL's
  `connect` rules pin them. `alerts/${clientid}`, as in the example above, publishes on
  `alerts/a/../admin` for a client that connects as `a/../admin`.

A rendered topic with a wildcard, NUL or `$share/`, or in the reserved `$SYS` tree, fails
the action, but `/` and other `$`-prefixed levels are valid topic names. Let only a plain
topic level through, in `WHERE`:

```sql
SELECT payload.device AS device, payload
FROM "ingest"
WHERE is_str(payload.device) AND regex_match(payload.device, '^[A-Za-z0-9_-]{1,64}\z')
```

`is_str` keeps a missing or non-string value from failing the rule. The pattern ends with
`\z`, not `$`: as in EMQX, `$` also matches before a final newline, so a value ending in
one would pass a `$` guard and put the newline in the topic ([regular
expressions](#functions)). `\z` is the very end, and means the same in EMQX. A
message that does not pass produces nothing. The cookbook's
[routing recipe](RULES-COOKBOOK.md#7-route-by-a-payload-field-safely) is the complete rule,
and its MQTT 5 recipe guards a user property the same way.

---

## Where rules run, and why it scales

- **On the connection task that read the publish**, after the ACL check and before the
  message reaches the hub. Connection tasks run in parallel on every core, so rule
  evaluation never touches the hub's single-threaded loop for client publishes.
- **Once per message, on the node it arrived at.** A message forwarded to another node
  is never evaluated again there, even though that node runs the same rules. Rule work
  is therefore spread across nodes exactly the way client connections are. It scales
  with the cluster as ingress does.
- **What a rule republishes is an ordinary publish.** It is routed, forwarded to other
  nodes, shared-subscription balanced, retained, queued for offline persistent sessions
  and quorum-replicated like a message a client sent. A subscriber on any node receives
  it.
- **A republished message re-enters the rule engine, as in EMQX**: it is a new message,
  and every rule whose `FROM` matches it runs on it, so rules chain ([Republished
  messages](#republished-messages)). It is evaluated on the same connection task as the
  message it came from, never on the hub loop.
- **Last Wills run rules too**, as in EMQX. The hub publishes a Will, so the hub
  evaluates it; this is the one place rule SQL runs on the hub. Evaluating a Will at
  CONNECT instead, on the connection task, would give it the wrong timestamps and miss
  any reload before the client went away. A rule that selects no Will topic costs a
  Will about 0.17 µs; one that matches costs what it costs any publish (see
  [Performance](#performance)), on top of the Will's own routing. A mass disconnect
  (a partition, a load-balancer restart) brings the Wills at once, so rules that match
  Will topics add to that burst. The exception: while the loaded rules call
  [`jq`](#jq), which may run for as long as its timeout allows, the hub hands a Will's
  rules to a task of their own and goes on.
- **A publish and its derived messages reach the hub as one command**, with every
  message they lead to through other rules. The hub routes the original first, then its
  derived messages, and only if it accepted the original: a refused publish produces
  nothing, so a resend cannot duplicate what its rules derived. The batch keeps the
  connection's place in the hub's FIFO data lane; it is bounded by the per-message
  limits below, so it holds the hub loop for at most the routing of 1,025 messages.
- **Derived messages are charged to the publisher's ingress credit** (ADR 0082), like
  the publish itself, before the batch is queued, so a rule that multiplies a publish
  cannot multiply what one connection may hold in the hub's queue. If the credit is
  not there, the connection gives back its original's credit and waits for the whole
  charge at once, holding none of it, so no connection holds credit while it waits for
  more. It waits the way any publish waiting for credit does: it stops reading its
  socket but keeps delivering to its client, and its keepalive is not enforced. (A QoS
  2 publish, whose PUBREC already waits in place for the hub's answer, waits for this
  credit in place too. While it waits the connection does nothing else: it delivers
  nothing to its client and notices neither a shutdown drain nor a hangup until the wait
  ends, which the hub's progress bounds, as it bounds the PUBREC's own wait. Its
  keepalive restarts when the wait ends.) The charge is
  clamped to the per-connection cap, so a batch larger than the cap still proceeds, as
  the largest single message does. Under `MQTTD_INGRESS_OVERLOAD=shed-qos0` a QoS 0
  publish never waits: if the credit for its derived messages is not there, they are
  dropped and counted as failed actions. What client/session events and Wills derive
  has no publish to charge ([below](#delivery-guarantees-qos-0-1-and-2)).

## Delivery guarantees: QoS 0, 1 and 2

| Inbound publish | What its rules' messages get |
|---|---|
| `QoS` 0 | Published at the `qos` each action sets. Nothing waits for them, because a QoS 0 publish has no acknowledgement. |
| `QoS` 1 | Every derived message at QoS ≥ 1 gets its own acknowledgement gate, and the **PUBACK waits for all of them**: when it is released, each derived message is stored wherever it was owed (durably where durability applies) or has failed and been counted. |
| `QoS` 2 | As for QoS 1, for the PUBREC. The broker's inbound exactly-once window covers the rules too: a DUP resend of an acknowledged packet id is answered without being forwarded again, so **its rules fire once**. |

**The publisher is told exactly what it would be told without rules — the original's
own answer.** Its derived messages never change it:

- **The hub refuses the original** (a brownout, a retained quota) as it routes it: it
  routes none of the derived messages, so nothing was stored for them anywhere and a
  resend duplicates nothing. The publisher gets the refusal.
- **A derived message fails** — the broker refuses it (a brownout refuses it because it
  needs storage), or cannot vouch for it (a durable write failed, or a peer refused a
  copy after a local one was stored): it is counted as a failed action
  (`mqttd_rule_actions_total{result="failed"}`) and the original's answer stands. The
  original was delivered; withholding its acknowledgement to retry a derived message
  would have the publisher resend it, and the broker re-deliver it, for as long as the
  condition lasts. A brownout refuses new growth writes, and a derived message is one.
- **The original's own fate is unknown**: the acknowledgement is withheld, the
  connection closes and the publisher retries, as for any publish.

One residual: a **peer node** can refuse the original (its verdict on a copy it was
forwarded) after this node's hub has already routed the derived messages. The
publisher is told the refusal, the derived messages stay delivered, and a resend
derives them again.

`tests/rules.rs` proves the first two over a real socket, under a brownout; the
answer table is a unit test (`rules::tests`).

A derived message is published **as no client**: MQTT 5 *No Local* does not suppress it
for the original publisher (in EMQX the rule is the sender, too), and a retained-quota
overflow delivers it live without retaining it rather than refusing the original.

**Client/session events and Wills** (below) hold back no acknowledgement, because there
is no publisher to answer. The messages their rules derive are routed ungated, as a
Will is: each action is counted `ok` once the broker has routed its message, and they
take no room in the table of publishes awaiting acknowledgement, so a burst of events —
a load balancer restarting, a partition healing — cannot crowd a client's publish out of
it. A durable copy one of them loses to a brownout is counted as a drop, as a Will's is,
in `mqttd_publish_dropped_total{reason="brownout"}`. A graceful
shutdown waits for them: the `client/disconnected` events (reason `shutdown`) raised as
the broker drains its connections are routed, and stored where they are owed (a
persistent session's offline queue, durably where durability applies), before the broker
exits. While it drains, what they derive for a subscriber or session on another node is
forwarded acked, and the drain waits for that node's answer too. A node that is itself
in a brownout refuses such a forward when it owes a durable copy there; the draining
node then sends it again unacked, and that node delivers it live. A shared group that
runs out of members to try (each refusing it, or its node dying) gets it unacked at the
first member tried that is still in the group. That wait is part of
the drain, bounded by `shutdown_grace_secs`; a second signal ends it. The drain does not
wait for:

- **forwards from a node draining in a brownout.** A brownout refuses an acknowledged
  publish that owes a durable copy outright, live copies and all, so a node in a brownout
  does not gate what it derives: it goes out live everywhere, as at any other time, with a
  refused durable copy counted as a drop.
- **more than the table of publishes awaiting acknowledgement holds** (65,536 messages or
  64 MiB, client publishes included). Past that the oldest are evicted and no longer
  waited for, and the drain logs how many of these messages it lost that way with a
  WARN (an evicted client publish is not lost: its publisher retries it). A node draining tens of thousands
  of connections under a presence rule, or fewer under a `FOREACH`, can reach it.
- **a peer link that is down for the whole drain.** A draining node does not redial, so
  what it owes there is lost at the grace deadline, with a WARN.

These messages are not charged to any connection's ingress credit,
because no publish carries them: each event, and each Will, is bounded by the per-message
limits instead (at most 1,024 derived messages, carrying at most 4 MiB together; a Will's
budget also grows with four times its payload).

**Authorization.** The ACL decides whether the *original* publish is accepted; rules
run only on accepted publishes. What a rule republishes is not checked against the
publisher's ACL. The rules file is operator configuration with the same trust as the
ACL file, so a rule can deliberately publish into topics the publisher cannot. A topic
built from the publisher's values needs a guard
([Security](#security-values-the-publisher-chooses)).

## The rules file

`[rules] file` in the config (or `MQTTD_RULES_FILE`) names a TOML file. Unset means no
rules. The configuration's `[rules]` table takes `file` and the settings of
[Watch and edit rules live](#watch-and-edit-rules-live): rules cannot be written in
`mqttd.toml` itself. Each rule is a table named by its id. EMQX writes the same structure
as `rule_engine.rules.<id>` in HOCON:

```toml
[rules.<id>]          # a letter or `_`, then up to 63 letters, digits, `_` or `-`
sql = '''...'''       # required: one SELECT or FOREACH statement
actions = [ ... ]     # zero or more; see Actions
enable = true         # default true; a disabled rule is loaded and listed by --check-rules, never run
description = ""      # optional
state = "<namespace>" # optional: the declared [state.<namespace>] its kv_* calls work on
```

Beside the rules a file may declare functions of its own, supplied as WebAssembly
modules: `[functions.<name>]`, an mqttd extension
([Your own functions](#your-own-functions-functionsname)), and namespaces for the state
its rules keep between messages: `[state.<name>]`, with the rule key `state`, an mqttd
extension too ([State](#state-what-a-rule-remembers)).

Loading is **all-or-nothing**: one rule that does not parse rejects the file. At
startup the broker refuses to boot, and on a reload the running rules stay in force.
Unknown keys are errors. The limits are 1,024 rules per file, 16 actions per rule,
64 KiB of SQL per rule, and 512 distinct regular-expression literals per file, of at
most 256 KiB together (a pattern written in `regex_match`, `regex_replace` or
`regex_extract`; the same pattern written twice is compiled once and counts once; past
them: `more than 512 distinct regular expressions in one rules file`, `more than 262144
bytes of distinct regular expressions in one rules file`). Each literal is compiled when
the file loads and kept while the rules run, so the file-wide limits keep a worst-case
load, reload or admin API check under a second and about 100 MiB (measured: 512 patterns
at PCRE2's size limit, 0.1 s and 14 MiB; four 61 KiB patterns of named groups, whose
compile time is quadratic, 0.6 s). A literal pattern that does not compile does not fail
the load — EMQX accepts such a rule too — but warns
(`regex_match(): invalid regular expression: missing closing parenthesis at position 1;
every call fails the rule, as in EMQX`), and the rule fails on every message that
reaches the call. An expression may be at most 256 levels deep, a chain of 256
operands such as `1 + 1 + …` (past it: `expression is more than 256 levels deep`), and
may nest at most 64 levels of parentheses, signs, `NOT`, function calls or array
literals inside each other (past it: `expression nests more than 64 levels deep`).
Evaluating an expression recurses once per level, so a deeper one is refused at load
rather than overflowing a stack when a message arrives. A
republish `qos` or `retain` written as a literal that can never be valid (`qos = 3`,
`retain = "yes"`) is refused at load too.

Per message, the limits protect the broker from what a publisher sends, because rules
often pass payload fields to functions. They apply to the message as a whole — every
rule, every `FOREACH` output — not to each call:

- a `FOREACH` iterates at most 10,000 elements and produces at most 256 outputs;
- all of a message's rules produce at most 1,024 effects, which together carry at most
  4 MiB plus four times the message's payload (topics, payloads and properties of the
  derived messages, and console lines) — counting the rules its republished messages
  run, at any depth; past it, further actions fail;
- its functions build at most 1 MiB beyond their inputs, together (`pad`'s length, a
  `replace` or `regex_replace` that substitutes a longer string at every match, a
  `join_to_string` separator);
- `map_put` / `mput` take a key path of at most 64 segments, and a timestamp must lie
  within the date range every time zone can render;
- all of a message's rules make at most 1,024 [state](#state-what-a-rule-remembers) calls,
  counting the rules its republished messages run, and what they read from state is part
  of the 1 MiB above.

Past a limit the function or action fails, so the rule fails (or the action does) and
is counted; the message itself is still routed. And whatever a message derives is
charged to its connection's ingress credit like any publish (above), so a rule cannot
multiply what a publisher may queue for the hub.

Rules evaluate in **id order**, and their derived messages are routed in that order
after the original. The order is byte-wise: `Zeta` runs before `alpha`, and `rule10`
before `rule9`. A subscriber sees that order among messages delivered at `QoS` 0, and
among those delivered at `QoS` 1 or 2; a `QoS` 0 message can reach it before a `QoS` 1
or 2 message routed just ahead of it.

## SQL

The grammar is EMQX's (`rulesql`), with the same operator precedence. Keywords are
case-insensitive. Four words are not, as in EMQX: the booleans `true` and `false` and
the operators `div` and `mod` are lower case only, and `TRUE` or `DIV` is a field name
([Gotchas](#gotchas)). Function names are case-sensitive too.

```sql
SELECT <field> [AS <alias>], ... FROM "<topic filter or event>", ... [WHERE <condition>]

FOREACH <array expression> [AS <name>]
  [DO <field> [AS <alias>], ...]
  [INCASE <condition>]
  FROM "<topic filter or event>", ...
  [WHERE <condition>]
```

**Quoting follows EMQX's grammar.** `'single quotes'` are string literals. `"double
quotes"` are *identifiers*: a topic filter in `FROM`, or a field name such as
`"my-field"` elsewhere. `WHERE name = "sensor_1"` compares `name` to a *field* called
`sensor_1`, as EMQX does. The loader warns when it sees that pattern; write
`'sensor_1'`. Inside a string literal, `''` is a single quote, which is why the SQL
belongs in a TOML `'''…'''` string ([Gotchas](#gotchas)).

| Construct | Example | Notes |
|---|---|---|
| Field path | `payload.a.b`, `pub_props.'User-Property'.foo` | A path into `payload` decodes the payload as JSON once per message. If the payload is not JSON, a rule that reads into it **fails**; one that only reads `payload` as a whole does not. JSON integers of any size stay exact. |
| Index | `payload.list[1]`, `payload.list[-1]` | 1-based; negative counts from the end; out of range is `undefined`. |
| Range | `payload.list[2..3]`, `[1..5]` | A slice, or the integers from one end to the other. |
| Array literal | `['a', 1 + 1]` | |
| Arithmetic | `+ - * / div mod` | `/` always gives a float; `div` and `mod` take integers. `+` concatenates when either side is a string. Integers never overflow; division by zero is an error. |
| Comparison | `= != <> < <= > >=` | `undefined` compares false with any value and equal to `undefined`. A number against a string converts the string by Erlang's syntax (`'5'`, `'5.0'`, `'1.5e3'`; not `' 5'` or `'1e3'`), and one that is not a number is an error. An integer and a float compare by exact value. A boolean or `null` against a string compares their text. Any other pair of types uses Erlang's term order (number < `false` < `null` < `true` < object < array < string), so `null > 30` is true ([Gotchas](#gotchas)). |
| Topic match | `topic =~ 'sensors/+/data'` | The MQTT filter match. |
| Logic | `AND OR NOT`, `x IN (...)`, `x NOT IN (...)` | A condition passes only on boolean `true`. `IN` matches exactly, so `1` is not in `(1.0)`. |
| `CASE` | `CASE WHEN x > 7 THEN 7 ELSE x END`, `CASE x WHEN 'a' THEN 1 END` | No match and no `ELSE` gives `undefined`. |
| Alias | `payload.x AS y`, `payload.x y`, `1 AS a.b` | A dotted alias builds a nested map. An unaliased path stores under its own path, so `payload.x` gives `{"payload":{"x":…}}`. |
| Comment | `-- to end of line` | |

`WHERE` sees what `SELECT` selected: `SELECT payload.x AS y FROM "t" WHERE y = 1`. A
later `SELECT` field can read an earlier alias.

How a name resolves depends on the clause, exactly as in EMQX's runtime:

- **Order.** Every `SELECT` field runs, left to right, before the `WHERE`. A field that
  fails fails the rule even when the `WHERE` would have turned the message away:
  `SELECT int(payload.x) AS y … WHERE 1 = 2` on `{"x":"abc"}` counts as `failed`.
- **A `SELECT` or `DO` field** reads what has been selected so far, then the input
  fields. A path that is `undefined` in the first is looked up in the second.
- **A `WHERE`** reads one map: the input fields with the selected ones merged over them.
  A selected top-level key hides the input's whole key, with no fall-through into it:
  - `SELECT payload.x … WHERE payload.y = 1` is false, because the selected `payload` is
    `{"x": …}`;
  - `SELECT payload.missing AS clientid … WHERE clientid = 'c1'` is false;
  - `SELECT 1 AS flags.custom … WHERE flags.retain = false` is false.
- **A `*`** copies the input fields over what has been selected before it:
  `SELECT 1 AS clientid, *` keeps the input's `clientid`, while `SELECT *, 1 AS clientid`
  keeps the alias.
- **In a `FOREACH`,** the `INCASE` reads that merged map with the element merged over it,
  before `DO` runs, so it cannot see `DO`'s aliases: write `INCASE s.t > 30`, not
  `INCASE t > 30`. A `DO` field reads what the `DO` has selected so far, then that
  merged map.

**`FOREACH`** produces one output per element of the array its last expression
evaluates to. Each output runs the rule's actions once. The element is `item` unless the
expression has an alias. Without `DO`, an output is every field plus the element, as in
EMQX. Leading expressions can name intermediate values:
`FOREACH payload.data AS d, d.sensors AS s DO s.name AS name FROM "t/#"`.

Within the same meaning, mqttd accepts a little more than EMQX: `AND`/`OR`/`NOT`/`IN` in
`SELECT`, keywords as path segments (`payload.from`), field access on a computed value
(`json_decode(payload).a`), and `1e5` float literals. Every statement EMQX accepts loads
in mqttd, but a statement that uses one of these does not load in EMQX:
[Differences from EMQX](#differences-from-emqx) lists them all. A condition is read more
widely too: `WHERE payload.flag`, `x NOT IN (…)` and `NOT (a AND b)` work in mqttd, where
EMQX creates the rule and fails it on each message
([Conditions EMQX fails](#conditions-emqx-fails-and-mqttd-evaluates)).

## Fields

### Messages: `FROM "<topic filter>"`

`FROM` takes MQTT topic filters. `#` and `+` follow MQTT rules, including that a
leading wildcard does not match a `$`-topic. A filter on `$SYS/…` matches only a Mosquitto
bridge's `$SYS/broker/connection/<id>/state`, the one `$SYS` topic clients may publish to:
the broker's own `$SYS` messages never run rules. A filter that cannot match even that
never matches anything, and the loader warns (`FROM "$SYS/brokers/#" never matches: …`).

| Field | Value |
|---|---|
| `id` | A unique message id (32 upper-case hex digits) |
| `clientid` | The publisher's client id; for a message a rule republished, that rule's id ([Republished messages](#republished-messages)) |
| `username` | Its CONNECT username, if it sent one (`undefined` otherwise, which `SELECT *` shows as `"username":"undefined"`, as EMQX's does) |
| `payload` | The payload: text if it is UTF-8, bytes otherwise |
| `peerhost` / `peername` | The publisher's IP / `ip:port`, as EMQX prints them (an IPv6 address unbracketed, an IPv4-mapped one as its IPv4 address); `undefined` for a session relocated from another node, whose socket is the relaying node |
| `topic` | The topic, with aliases resolved |
| `qos` | 0, 1 or 2 |
| `flags` | `{"dup": false, "retain": …}`. `dup` is always `false`, as in EMQX, which runs the rules on the message with its DUP flag cleared (`emqx_message:clean_dup/1`). A message republished in a chain an event started has `{"retain": …}` alone ([Republished messages](#republished-messages)) |
| `pub_props` | MQTT 5 properties under their spec names: `User-Property` (a map; a repeated key keeps its last value), `User-Property-Pairs` (every pair, in order), `Content-Type`, `Response-Topic`, `Correlation-Data`, `Payload-Format-Indicator`, `Message-Expiry-Interval`. A publish that carried none (every MQTT 3.1.1 publish) has only an empty `User-Property` map, so `${pub_props.'Content-Type'}` renders `undefined`. |
| `publish_received_at` / `timestamp` | Milliseconds since the epoch: when the broker received the message / when the rules looked at it. Each is read once per message, so every reference in every rule sees the same value, and `timestamp` is never earlier than `publish_received_at` |
| `node` | This node's id |
| `event` | `message.publish` |
| `metadata` | `{"rule_id": …}` |
| `client_attrs` | `{}`: mqttd has no client attributes |

### Events: `FROM "$events/…"`

Both EMQX spellings work, for example `$events/client/connected` and
`$events/client_connected` (`client/ping` has only the one, as in EMQX). A `FROM` filter
with a wildcard selects every event whose topic it matches, as EMQX's does:
`"$events/client/+"` selects the four client events, `"$events/auth/#"` the two
authentication and authorization events, `"$events/message/+"` the four
[message events](#message-events), `"$events/#"` all of EMQX's. mqttd's own
[`$events/state/expired`](#when-a-key-expires-eventsstateexpired) is selected only by that
exact name, never by a wildcard. A filter that matches only
events mqttd does not raise (`"$events/sys/+"`, the alarms) is refused at load; one that
also matches some it does (`"$events/#"`) loads, with a warning that names the ones it
does not.

`"$events/#"` includes the message events, which are raised per delivery: a rule that
selects them is evaluated for every message every subscriber is sent
([what they cost](#message-events)). Select the events you mean.

Every event has `event` (EMQX's hook name, such as `client.connected`), `timestamp` (when
it was raised, in milliseconds), `node`, `clientid` and `username` (`undefined` when the
client sent none, which `SELECT *` shows as `"username":"undefined"`, as EMQX's does). Each event's other fields are exactly the ones EMQX's builder for it sets
(`emqx_rule_events:eventmsg_*`), with the same names, types and values:

| Event | Its other fields |
|---|---|
| `$events/client/connected` | `peername`, `sockname`, `proto_name` (`MQTT`), `proto_ver` (4 or 5), `keepalive`, `clean_start`, `receive_maximum`, `expiry_interval` (**seconds**), `is_bridge`, `conn_props`, `connected_at`, `client_attrs` |
| `$events/client/disconnected` | `reason`, `peername`, `sockname`, `proto_name`, `proto_ver`, `disconn_props`, `connected_at`, `disconnected_at`, `client_attrs` |
| `$events/client/connack` | `reason_code`, `peername`, `sockname`, `proto_name`, `proto_ver`, `keepalive`, `clean_start`, `expiry_interval` (**milliseconds**), `conn_props`, and `connected_at` for a success |
| `$events/client/ping` | `peername`, `sockname`, `proto_name`, `proto_ver`, `keepalive`, `clean_start`, `expiry_interval` (**milliseconds**), `conn_props` |
| `$events/auth/check_authn_complete` | `peername`, `reason_code`, `is_anonymous`, `is_superuser`, `client_attrs` |
| `$events/auth/check_authz_complete` | `peername`, `peerhost`, `topic`, `action`, `authz_source`, `result`, `client_attrs` |
| `$events/session/subscribed` | `peerhost`, `peername`, `topic`, `qos` (as granted), `sub_props`, `client_attrs`. One event per filter the SUBACK granted. |
| `$events/session/unsubscribed` | `peerhost`, `peername`, `topic`, `qos` (as the removed subscription had been granted), `unsub_props`, `client_attrs`. One event per filter actually removed. |

What the values are:

- **Addresses.** `peername` and `sockname` are `ip:port`, `peerhost` the IP, as EMQX prints
  them: an IPv6 address unbracketed (`::1:1883`), an IPv4-mapped one as its IPv4 address.
  `sockname` is the listener's address the client connected to. A session relocated from
  another node has none of them: its socket is the relaying node's.
- **`expiry_interval`** is the Session Expiry Interval agreed at CONNECT: in seconds on
  `client/connected`, in milliseconds on `client/connack` and `client/ping`, as EMQX has it
  (its connected event divides by 1000; the other two do not). An MQTT 3.1.1 client without
  clean session keeps its session for as long as mqttd keeps one, 4294967295 seconds.
- **`receive_maximum`** is the client's Receive Maximum (65535 when it sent none) capped by
  `limits.max_inflight_messages`, as the broker applies it.
- **`is_bridge`** is `false`: mqttd refuses the bridge-mode protocol levels, so no client
  it serves set the bit.
- **Property maps** (`conn_props`, `disconn_props`, `sub_props`, `unsub_props`) are the
  properties of the CONNECT, the client's DISCONNECT, the SUBSCRIBE or the UNSUBSCRIBE,
  under their MQTT 5 names, as `pub_props` prints them: `User-Property` is always there
  (an empty map when there were none, and for every MQTT 3.1.1 packet),
  `User-Property-Pairs` lists every pair in order when there was one, and the rest keep
  their names (`Session-Expiry-Interval`, `Receive-Maximum`, `Subscription-Identifier`,
  `Reason-String`, …). `disconn_props` is only `{"User-Property": {}}` when the client sent
  no DISCONNECT.
- **`reason`** (`client/disconnected`) is EMQX's: `normal` for a client DISCONNECT with
  reason `0x00`, and EMQX's name for any other code it carries
  (`disconnect_with_will_message` for `0x04`, `unspecified_error`, …); `takenover` when the
  same client id connected again without clean start, `discarded` when it did with clean
  start; `kicked` for an operator's kick or purge; `not_authorized` when its identity was
  revoked; `keepalive_timeout`; the reason code's name when the broker closed it for a
  protocol violation (`protocol_error`, `topic_alias_invalid`, `topic_name_invalid`,
  `receive_maximum_exceeded`, …) or because it could not serve it (`server_busy`,
  `use_another_server`, `quota_exceeded`, …), whether it could tell an MQTT 3.1.1 client
  so or not; `frame_error` (`frame_too_large` over the packet ceiling) for a packet it
  could not decode; `tcp_closed` (`ssl_closed` over TLS) when the client closed the socket,
  or the socket error (`econnreset`, `etimedout`, …); `shutdown` when the broker is
  stopping.
- **`reason_code`** (`client/connack`) is EMQX's name for the CONNACK's code: `success`,
  `client_identifier_not_valid`, `bad_username_or_password`, `not_authorized`,
  `bad_authentication_method`, `server_unavailable`, `quota_exceeded`, …, the MQTT 5 name
  for an MQTT 3.1.1 client too (as EMQX decides in MQTT 5 codes). A refused CONNECT raises
  it, and so does a success, right after `client/connected` (EMQX's order).
- **`reason_code`** (`auth/check_authn_complete`) is `success` or why authentication
  failed (`bad_username_or_password`, `not_authorized`, `bad_authentication_method`).
  `is_anonymous` is `true` for a client admitted without credentials (EMQX sets it when
  it admits a client without authenticating it, on a listener with authentication off);
  `is_superuser` is `false`, since mqttd has no superusers. It is raised for every CONNECT that reaches
  authentication, and for an MQTT 5 re-authentication.
- **`check_authz_complete`** is raised for every publish (a Will's, at CONNECT, included)
  and every SUBSCRIBE filter: `action` is `publish` or `subscribe`, `result` `allow` or
  `deny`, and `authz_source` is `file` when a rule of the ACL file decided and `default`
  when none did (or there is no ACL), EMQX's names for its file source and for
  `authorization.no_match`. A publish to `$SYS`, which the broker refuses whatever the ACL
  says, is a `default` denial.

An event no rule selects costs nothing: the broker checks for a rule before it builds the
event, which matters for `client/ping` and `auth/check_authz_complete`, raised on every
PINGREQ and every publish. A client, session or authorization event has no `payload`, so
a republish from a rule on one needs one of its own:

```toml
[rules.presence]
sql = '''
SELECT clientid, event, timestamp
FROM "$events/client/connected", "$events/client/disconnected"
'''
actions = [
  { function = "republish", args = { topic = "presence/events", qos = 1, payload = "${.}" } },
]
```

Each connect and disconnect then publishes, for example,
`{"clientid":"sensor-7","event":"client.connected","timestamp":1791393256611}`. (Selecting
`reason` too would put `"reason":"undefined"` in every connect's output: a connect has no
reason.)

The cookbook's [presence recipe](RULES-COOKBOOK.md#11-device-presence-from-connect-and-disconnect-events)
keeps one retained status per device.

The alarm events (`sys/alarm_activated`, `sys/alarm_deactivated`) and the schema
validation and message transformation events are not raised: mqttd has no alarms, schema
registry or message transformations. A rule that selects one by name is refused at load.

### Message events

Four events follow a message after its publish, as in EMQX
(`emqx_rule_events:eventmsg_delivered/2`, `eventmsg_acked/2`, `eventmsg_dropped/2`,
`eventmsg_delivery_dropped/3`), each also under its older spelling:

| Event | Also | Raised |
|---|---|---|
| `$events/message/delivered` | `$events/message_delivered` | For every PUBLISH the broker sends a subscriber, at any QoS: once per subscriber per send. A resend when a session resumes is a delivery again, with `flags.dup` `true`. A queued message is delivered when it is sent, not when it is queued. |
| `$events/message/acked` | `$events/message_acked` | When the subscriber acknowledges a delivery: its PUBACK at QoS 1, its PUBREC at QoS 2 (not again at the PUBCOMP). Never at QoS 0. |
| `$events/message/dropped` | `$events/message_dropped` | When a publish reaches no subscriber: `reason` is `no_subscribers`. |
| `$events/message/delivery_dropped` | `$events/delivery_dropped` | When a message is dropped on its way to one subscriber; `reason` says why. |

Their fields are EMQX's, with its names, types and values (checked against EMQX 6.3.1's
output for the same exchanges):

| Field | Value |
|---|---|
| `id` | The message's id: the one its publish's rules saw, and the same on every event about it |
| `from_clientid`, `from_username` | The publisher's client id and username (`delivered`, `acked`, `delivery_dropped`). For a message a rule republished, the rule's id and `undefined` |
| `clientid`, `username`, `peerhost`, `peername` | The **subscriber's** on `delivered`, `acked` and `delivery_dropped`; the **publisher's** on `dropped`. Always present, `undefined` where there is none |
| `topic`, `payload` | The message's. `payload.<field>` reads it as JSON, as on a publish |
| `qos` | The delivery's QoS on `delivered` and `acked` (a QoS 1 publish to a QoS 0 subscription is delivered, and reported, at 0); the message's on the two drop events |
| `flags` | `{"dup": …, "retain": …}` as sent: `dup` on a resend, `retain` on a retained message sent at subscribe (or to a Retain As Published subscription) |
| `pub_props` | The PUBLISH's properties as sent: the publisher's, the subscription's `Subscription-Identifier` (when several of the client's subscriptions match, mqttd sends one PUBLISH carrying each identifier, and this shows one of them), and what is left of its `Message-Expiry-Interval`; on the drop events, the publisher's |
| `puback_props` | `acked` only: the PUBACK's or PUBREC's properties (`Reason-String`, user properties), `{"User-Property": {}}` when it carried none |
| `reason` | The two drop events: see below |
| `publish_received_at` | When the broker received the publish |
| `event`, `timestamp`, `node` | `message.delivered`, `message.acked`, `message.dropped` or `delivery.dropped`; when the event was raised; the node that raised it |

```toml
[rules.undelivered]
sql = '''
SELECT clientid, from_clientid, topic, reason
FROM "$events/message/delivery_dropped"
'''
actions = [
  { function = "republish", args = { topic = "ops/undelivered/${clientid}", payload = "${.}", qos = 0 } },
]
```

**Why a delivery was dropped** (`delivery_dropped`'s `reason`):

| `reason` | When |
|---|---|
| `no_local` | The subscriber published the message itself, to a topic it subscribes with No Local. It is both parties of the event. |
| `expired` | A message queued for an offline session outlived its Message Expiry Interval; raised when the session resumes. Its `Message-Expiry-Interval` reads `0` (EMQX shows the interval it was published with). |
| `queue_full` | The subscriber's queue had no room: an offline session's queue under `reject-newest` refused the message; a slow subscriber's flow-control backlog evicted its oldest; or a QoS 0 message was shed for a subscriber that has stopped reading. |
| `too_large` | The message exceeds the subscriber's Maximum Packet Size. **mqttd only**: EMQX counts this drop and raises no event for it. No `delivered` is raised for the packet that was not sent. |

EMQX's other reasons do not occur: `qos0_msg` (its `mqueue_store_qos0 = false`; mqttd
queues QoS 0 for an offline persistent session) and `subscription_filter` (mqttd has no
subscription filters). Not every mqttd drop raises the event: an offline session's queue
under the default `drop-oldest` evicts its oldest message without reading it back, so it
raises none for it (EMQX reports the evicted message), and the broker's own overload
sheds (`mqttd_publish_dropped_total` reasons `append-backlog-full`,
`outbound-id-write-failed`, `retained-replay-client-offline`, `peer-backlog`) raise none
either.

`message/dropped` is raised for a publish with no subscriber on any node — no
subscription matches, no shared group takes it, and no peer has a subscriber for it.
A queue for an offline session is a subscriber, and so is the publisher's own No Local
subscription (that is a dropped *delivery*, as in EMQX). A retained publish nobody
subscribes to is dropped too: keeping it for later subscribers is not delivering it. A
publish the broker refuses (the ACL, a quota) is not a drop. EMQX's other two reasons,
`packet_identifier_inuse` and `receive_maximum_exceeded`, are raised for an inbound QoS 2
publish as EMQX raises them: one that reuses, without the DUP flag, a packet id still
waiting for its PUBREL (a resend *with* DUP is a retransmission and raises nothing), and
one beyond the Receive Maximum (which mqttd then disconnects for).

**Where they are raised.** `delivered`, `acked` and `delivery_dropped` on the
subscriber's node, `dropped` on the node the publish arrived at — and, as in EMQX, on a
node a publish was forwarded to when its subscriber there has just gone. Rules are a
per-node file, so each node raises them for its own rules. A session that is offline has
no connection to ask: a `delivery_dropped` for it knows its `clientid` only, and
`username`, `peerhost` and `peername` are `undefined` (EMQX's session remembers them).

**Who published it.** What these events say about the publisher — `id`,
`from_clientid`, `from_username`, `publish_received_at`, and `message/dropped`'s client
fields — travels with the message from the node it was published on, including across
the cluster. It is not part of the durable record. When a message no longer carries it
the events are still raised: the publisher's fields are `undefined`, `id` is a fresh one,
and `publish_received_at` is the event's own time. That is the case for

- a message read back from disk: one replayed from a persistent session's queue when
  the session resumes, or a retained message sent at subscribe, on a node with a
  persistent store (the in-memory stores keep it);
- a message forwarded by a node running a release before these events (a rolling
  upgrade), or published elsewhere in the second before that node learned this node's
  rules select them.

**Loops.** A rule that republishes from a message event does not republish again from
the event about its own republished message, so a subscriber of what the rule publishes
cannot drive it in a circle (EMQX's `republish_by` guard). Rules republishing into each
other through these events stop 32 republishes deep, as rules republishing into each
other's `FROM` do ([Republished messages](#republished-messages)); in EMQX they do not
stop. A message that no longer carries its publisher has lost both guards: give such a
rule a `WHERE` on `topic` that its own output does not match.

**What they cost.** Nothing while no rule selects one: a publish, a delivery and an
acknowledgement cost what they did before. While a rule here — or on another node of the
cluster — selects one, each publish allocates one small record of its publisher, shared
by all its deliveries, and nodes forward it to the nodes that asked. A rule on
`message/delivered` or `message/acked` is then evaluated on the subscriber's connection
task for every delivery, so it scales with connections as publish rules do
([Where rules run](#where-rules-run-and-why-it-scales)), and a rule on
`message/acked` keeps each unacknowledged delivery's message until its acknowledgement.
The two drop events are noticed by the broker's routing task and evaluated elsewhere:
on the connection of the client they are about, or, for a client that is not connected,
on one task of their own — which sheds events, and says so in the log, if a flood of
drops outruns it. The broker's own `$SYS` messages raise none of the four.

## Functions

Every function below is named, typed and behaves as in EMQX's built-in function
reference — and where that reference and EMQX's source disagree, as the source runs (EMQX
6.3.1 is the oracle the tests are checked against). That reference's examples run as this
engine's unit tests (`crates/mqtt-rules/src/tests_emqx_examples.rs`); where a value differs from the
reference's text, the test says why: a typo in the reference, a last-digit difference in a
transcendental function (Erlang's math library and Rust's round the last bit differently),
or `is_empty` of a missing value (below). A function given the wrong type fails the rule. An unknown function or a wrong argument count fails the
**load**, not the first message.

| Group | Functions |
|---|---|
| Math | `abs`, `acos`, `acosh`, `asin`, `asinh`, `atan`, `atanh`, `ceil`, `cos`, `cosh`, `exp`, `floor`, `fmod`, `log`, `log10`, `log2`, `round`, `power`, `random`, `sin`, `sinh`, `sqrt`, `tan`, `tanh` |
| Type checks | `is_array`, `is_bool`, `is_float`, `is_int`, `is_map`, `is_null`, `is_not_null`, `is_null_var`, `is_not_null_var`, `is_num`, `is_str`, `is_empty` |
| Conversion | `bool`, `float`, `float2str`, `int`, `str`, `str_utf8`, `str_utf16_le`, `map` |
| Strings | `ascii`, `concat`, `find`, `join_to_string`, `lower`, `ltrim`, `pad`, `regex_match`, `regex_replace`, `regex_extract`, `replace`, `reverse`, `rm_prefix`, `rtrim` (and `rtrim(S, Chars)`), `split`, `sprintf`, `sprintf_s` (`sprintf` with the arguments as one array), `strlen`, `substr`, `tokens`, `trim`, `unescape`, `upper` |
| Maps | `map_new`, `map_get`, `map_put`, `mget`, `mput`, `map_keys`, `map_values`, `map_size`, `map_to_entries`, `map_to_redis_hset_args` |
| Arrays | `contains`, `first`, `last`, `length`, `nth`, `sublist` |
| Hashing | `md5`, `sha`, `sha256`, `hash` (`hash('sha3_256', Data)`: any digest Erlang's `crypto:hash/2` offers — `md4`, `md5`, `sha`/`sha1`, `sha224`…`sha512`, `sha512_224`, `sha512_256`, `sha3_224`…`sha3_512`, `shake128`, `shake256`, `blake2b`, `blake2s`, `ripemd160`, `sm3`), `hash_to_range`, `map_to_range` |
| Bits | `bitand`, `bitor`, `bitxor`, `bitnot`, `bitsl`, `bitsr` |
| Bit sequences | `bitsize`, `bytesize` (the reference spells it `byteszie`), `subbits` |
| Compression | `gzip`, `gunzip`, `zip`, `unzip`, `zip_compress`, `zip_uncompress`, `lz4_compress`, `lz4_uncompress` |
| Encoding | `base64_encode`, `base64_decode` (both with `'urlsafe'` / `'no_padding'`), `json_decode`, `json_encode`, `bin2hexstr`, `hexstr2bin` (both with an optional prefix: `bin2hexstr(B, '0x')`), `sqlserver_bin2hexstr` |
| Time | `now_timestamp`, `now_rfc3339`, `unix_ts_to_rfc3339`, `rfc3339_to_unix_ts`, `timezone_to_offset_seconds` (alias `timezone_to_second`), `format_date` (without the time argument: now), `date_to_unix_ts` |
| System | `getenv` (`getenv('FOO')` reads the environment variable `EMQXVAR_FOO`; unset is `''`) |
| UUID | `uuid_v4`, `uuid_v4_no_hyphen` |
| jq | `jq` (`jq(Program, Input)` and `jq(Program, Input, TimeoutMs)`): off unless the operator switches it on, [below](#jq) |
| State | EMQX's `kv_store_put`, `kv_store_get`, `kv_store_del` and `proc_dict_put`, `proc_dict_get`, `proc_dict_del`; mqttd's own `kv_get`, `kv_set`, `kv_set_once`, `kv_incr`, `kv_max`, `kv_min`, `kv_add`, `kv_del`, `kv_ttl`, `kv_held`, `kv_changed`, `kv_hll_add`, `kv_hll_count`: what a rule remembers between messages, [below](#state-what-a-rule-remembers) |
| Conditional | `coalesce`, `coalesce_ne` |
| Legacy accessors | `topic` (`topic(n)` is the nth level, counting from 1: `topic(1)` of `a/b/c` is `a`), `clientid`, `username`, `qos`, `msgid`, `flags`, `flag`, `peerhost`, `clientip`, `payload` (`payload('a.b')` is a path) |
| Callable in EMQX, undocumented there | `div(a, b)`, `mod(a, b)` (the operators in call form), `eq` (Erlang `==`), `null()` (a missing value), `join_to_sql_values_string`, `contains_topic`, `contains_topic_match` — EMQX's take topic filters as maps with an *atom* key, which no rule value has, so any array gives `false` |

Traps that EMQX's reference states only in passing, each checked against this engine:

- `split('a,,b', ',')` drops the empty field (`["a","b"]`); `split('a,,b', ',', 'notrim')`
  keeps it (`["a","","b"]`), so CSV columns stay in place.
- `substr('hello', 1, 3)` is `ell`: `substr` counts from 0, while `nth` and indexes count
  from 1.
- `regex_extract` returns an array of the groups (`["42"]`), empty when nothing matches,
  and `nth(1, [])` fails the rule. A group that did not take part is `""`, except after
  the last one that did: `regex_extract('abc', '(x)?(b)')` is `["","b"]`, but
  `regex_extract('abc', '(b)(x)?')` is `["b"]`.
- Regular expressions are Erlang's `re`, as in EMQX: **PCRE2 on bytes**. `.` is one
  byte, so `regex_replace('é', '.', 'x')` is `xx` and `'^.$'` does not match `é`; `\d`,
  `\w`, `\s` and `[[:alpha:]]` are ASCII (`'^\d$'` does not match `٣`), and `(?i)` folds
  ASCII letters only. `(*UTF)` at the start of a pattern makes it match characters, and
  fails the rule on a subject that is not UTF-8. Backreferences, look-around, atomic
  groups, possessive quantifiers, recursion, conditionals and backtracking verbs all
  work. A pattern that does not compile fails the rule when the call runs.
- `$` also matches before a newline that ends the subject: `regex_match` of `abc` plus a
  newline against `'abc$'` is `true`. `\z` is the very end; use it where a trailing
  newline must not pass, as in a guard on a value that becomes a topic level.
- Backtracking is bounded as OTP bounds it: a match gives up after 10,000,000 steps, or
  10,000,000 levels deep, from one start position, and a match that gives up is **no
  match** — `false`, no further replacement, `[]` — not a failed rule, as in EMQX. The
  bound is per start position, so a pattern that fails slowly at every position of a long
  subject costs that at each, here as in EMQX.
  `'^(a+)+$'` against 40 `a`s and a `b` gives up after about 0.15 s (0.4 s in EMQX).
  The memory a match may take for backtracking is bounded too, at 64 MiB where OTP's
  bound is 20 GB: `'^(a|b)*$'` gives up (no match) past about 220 KB of
  subject, `'^(?:a|b)*$'` past about 330 KB, where EMQX matches up to several MB.
- `round` takes one argument: `round(2.567, 2)` fails the load. `round`, `ceil` and
  `floor` give an integer of any size (`ceil(1.0e20)` is `100000000000000000000`).
- `abs` takes an integer only: `abs(-1.5)` fails, as in EMQX. `float2str` takes a float
  only (`float2str(5, 2)` fails), and prints as `str` does with its own decimals,
  rounding a half away from zero (`float2str(0.125, 2)` is `0.13`).
- `unix_ts_to_rfc3339` and `now_rfc3339` write the broker host's local time zone, as EMQX
  does (`+00:00` on a host or container set to UTC). `format_date` with an explicit offset
  (`'+01:00'`) gives the same text on every host.
- `format_date` (and `date_to_unix_ts`) with the offset `'local'` uses the host's offset
  *now*, not the one in effect at the instant being formatted: in summer, a winter
  timestamp comes out an hour off from what `unix_ts_to_rfc3339` writes for it.
- `is_empty` of a missing value fails the rule
  (`is_empty(): expected an array or a map, got a undefined`); EMQX documents it as
  `false`. Guard it: `is_not_null(payload.list) AND is_empty(payload.list)`. A string
  must be `''` or hold a JSON *object*: `is_empty('[]')` fails, as in EMQX.
- The string functions count and match **grapheme clusters**, as Erlang's `string` module
  does: `strlen(unescape('a\r\nb'))` is 3 and a flag emoji is one character. A search
  matches where the pattern's last character is a whole cluster on its own: `\r` is not
  found in `a\r\nb`, but `\n` is. `tokens` works on bytes, so each byte of a separator
  string separates and `\r\n` is split only by `'nocrlf'`. `reverse` writes each character
  as one byte: `é` comes out as the Latin-1 byte `E9`, and text with a character above
  U+00FF (`€`, a combining accent) fails it. `ascii` is the first *byte*. `true` and
  `false` are strings to these functions (`upper(true)` is `TRUE`).
- A doubled quote does not end a string literal but stays doubled (`'it''s'` is
  `it''s`), and every quote at either end is stripped (`'''x'''` is `x`). To put a quote
  in a string, take it from the payload or use `unescape('it\x27s')`.
- `sprintf` is Erlang's `io_lib:format`: `~s` takes text (a number fails it), `~p` and
  `~w` print Erlang terms (`~p` of `'abc'` is `<<"abc">>`, `~w` is `<<97,98,99>>`, an
  array of character codes `~p`s as `"hi"`), floats print in Erlang's notation (`1.0e5`),
  and widths, precisions and padding (`~-8.3.0f`) follow `io:fwrite`. The output must fit
  in bytes: `~ts` of `'€'` fails. `~p` keeps a long term on one line where EMQX breaks it.
- `regex_replace`'s replacement is `re:replace`'s: `\1`, `\g1` and `\g{1}` are group 1,
  `&` (or `\g{0}`) the whole match, a backslash before anything else that character
  (`\0` is `0`, `\&` is `&`), and `$` is an ordinary character.
- `subbits` returns `undefined` when the start is outside the binary, takes the bits to
  the end when the length is negative or too long, and fails on a NaN or infinite float.
  An integer comes out at any width. Erlang can return a bit string that is not a whole
  number of bytes; this engine cannot represent one and fails the rule instead.
- The compression functions produce EMQX's bytes exactly (the same C zlib and liblz4). A
  decompression stops, failing the rule, once its output would pass the 1 MiB per-message
  growth budget, so a small payload cannot inflate into gigabytes.

**Not implemented:** schema registry and Sparkplug B
(`schema_encode`, `schema_decode`, `schema_check`, `sparkplug_encode`,
`sparkplug_decode`); `maptab_lookup`; the MongoDB date helpers; `term_encode` and
`term_decode`. A rule that calls one is refused at load. EMQX's `kv_store_*` and
`proc_dict_*` are provided: [State](#state-what-a-rule-remembers). `getenv` reads only
variables named
`EMQXVAR_…`, as EMQX's does, so the operator chooses what a rule can see.

### `jq`

`jq(Program, Input)` and `jq(Program, Input, TimeoutMs)` run a [jq](https://jqlang.org)
program over a value and return the array of its outputs, as EMQX's do:

```sql
SELECT jq('.readings | map(select(.temp > 50)) | length', payload) AS hot
FROM "sensors/+/data"
```

`hot` is `[2]` for a payload with two such readings: one element per output of the
program, so a program with one output still gives an array of one. `first(jq(…))` takes
that one, and `FOREACH jq(…)` makes one output of the rule per output of the program:

```console
$ MQTTD_RULES_JQ=1 mqttd --rule-test --sql "SELECT jq('.a, .b', payload) AS both, first(jq('.a + .b', payload)) AS sum FROM \"t/#\"" --payload '{"a": 1, "b": 2}'
{"both":[1,2],"sum":3}
```

It is the real jq, built from the sources EMQX's own jq is built from (its fork
of jq 1.8.1), compiled to WebAssembly and run in a sandbox inside the broker
([ADR 0086](adr/0086-wasm-rule-functions.md)). A fault in jq fails the rule; it cannot
reach the broker's memory, files, sockets or environment.

**What it is for.** What rule SQL has no way to say: a sum, an average or a maximum over
an array, grouping, a payload whose shape is not known in advance, a change at every
depth of a document. And rules that arrive from EMQX with `jq` in them, which then run
unchanged. It is not for reading a field, filtering or splitting an array: rule SQL does
those in a microsecond or two, and a `jq` call costs tens of them
([What jq costs](#what-jq-costs)). The cookbook has both: jq rules worth their cost, and the plain SQL
for the common cases ([RULES-COOKBOOK.md](RULES-COOKBOOK.md#jq-when-it-earns-its-cost)).

**It is off by default**, and a rules file that calls it does not load while it is off:

```console
$ mqttd --rule-test --sql "SELECT jq('.a', payload) AS a FROM \"t/#\""
rule test FAILED: jq is switched off: set `rules.jq = true` to use it (see RULES.md for what it needs from the host) (line 1, column 8, near `jq('.a', payload) AS a F`)
```

Switch it on in the broker's configuration, on every node (rules are a per-node file, and a
node with it off refuses a rules file its neighbours load):

```toml
[rules]
jq = true                        # MQTTD_RULES_JQ=1
# jq_default_timeout_ms = 10000  # what jq/2 runs under: EMQX's default, ten seconds
# jq_env = ["SITE"]              # the only variables $ENV and env show a program
# function_max_ms = 10000        # the longest any one jq or module call may run
```

| Key | Environment | Default | |
|---|---|---|---|
| `rules.jq` | `MQTTD_RULES_JQ` | `false` | Whether rules may call `jq`. |
| `rules.jq_default_timeout_ms` | `MQTTD_RULES_JQ_DEFAULT_TIMEOUT_MS` | `10000` | The timeout of `jq/2`, in milliseconds; `jq/3` names its own. At most `rules.function_max_ms`. |
| `rules.jq_env` | `MQTTD_RULES_JQ_ENV` (`,`-separated) | empty | The environment variables a program reads as `$ENV.NAME` or `env.NAME`. |
| `rules.function_max_ms` | `MQTTD_RULES_FUNCTION_MAX_MS` | `10000` | The ceiling: the longest any one call of `jq`, or of a function of [a module of your own](#your-own-functions-functionsname), may run, in milliseconds, 1 to 600000. `jq/3` cannot ask for more, whatever its third argument says or a payload supplies ([Long jq calls](#long-jq-calls)). |

All four are read at startup; a reload reports a change to them as needing a restart.
`--check-rules` and `--rule-test` read them from the effective configuration (`--config`,
`MQTTD_*`), so a file or a statement is checked as the broker would load it.

Ten seconds is EMQX's default, kept so that a rule ported from EMQX behaves the same. It
is far more than a program over one message needs (a call on a 1 KB payload takes well
under a millisecond), and a call holds a thread and an instance's memory for as long as
it runs ([Long jq calls](#long-jq-calls)). Unless a ported rule depends on it, set
`jq_default_timeout_ms` to what your slowest program needs, with room: `100` is generous.

`function_max_ms` is the bound nothing in a rule or a payload can raise. `jq/2` runs
under `jq_default_timeout_ms` and `jq/3` under its third argument, and both under the
ceiling: a `jq/3` that asks for more **runs, with the ceiling as its timeout**, and if
it is still running then it fails as any timeout does, with the ceiling's milliseconds
in the error. A program that ends in time is not affected, whatever it asked for. With
`jq` on, a `jq_default_timeout_ms` above the ceiling is a configuration error that names
both keys, so lower the two together:

```console
$ MQTTD_RULES_JQ=1 MQTTD_RULES_FUNCTION_MAX_MS=200 mqttd --check-config
config INVALID: invalid configuration: rules.jq_default_timeout_ms (MQTTD_RULES_JQ_DEFAULT_TIMEOUT_MS) is 10000, more than rules.function_max_ms (MQTTD_RULES_FUNCTION_MAX_MS), the 200 ms any one jq or module call may take: lower the first or raise the second
```

`mqttd --check-config` prints the ceiling in force (`rules.function_max_ms is 200: no jq
or module call runs longer, whatever a rule or a payload asks for`), and
`GET /admin/v1/rules` has it as `function_max_ms`.

#### What jq needs from the host

jq runs as machine code, compiled from the module when
rules that call it are first loaded: at boot, on a reload or on an admin API write, never
when a message arrives. That needs memory the process may map executable, which some
hardening forbids. By packaging:

| Where the broker runs | What to do beyond `rules.jq = true` |
|---|---|
| A plain process | Nothing. |
| The systemd unit this repository ships | Set `MemoryDenyWriteExecute=false` in a drop-in (below). The unit ships with `true`, and under it a rules file that calls `jq` does not load. |
| The container image, as `deploy/compose` runs it | Nothing. Read-only root file system, all capabilities dropped, `no-new-privileges`, uid 65532 and Docker's default seccomp profile all leave executable memory alone. Checked with a static build of this tree in the release image's base image, run with those settings (Docker 28.5, Linux arm64): `--check-config` reports that the host allows compiled code, and a `jq` rule evaluates. |
| Kubernetes, the Helm chart | Nothing. The chart's security context (non-root, no privilege escalation, read-only root file system, all capabilities dropped) does not forbid it, and the chart sets no seccomp profile. Adding `seccompProfile: {type: RuntimeDefault}`, which the "restricted" Pod Security Standard asks for, does not forbid it either. Checked on a kind cluster (Kubernetes 1.36, containerd 2.3, Linux arm64) with pods carrying the chart's security context, with and without `RuntimeDefault`. **Not tested on a managed cluster**, nor on nodes with SELinux enforcing or a seccomp profile of your own: run the check below there. |
| A seccomp profile that denies `mprotect(PROT_EXEC)`, or an SELinux policy that denies the broker's domain `execmem` | Lift that rule for the broker, or do without `jq`: there is no slower mode that runs under it. |

Under systemd, three steps, on every node:

```sh
sudo systemctl edit mqttd          # opens /etc/systemd/system/mqttd.service.d/override.conf
```

```ini
[Service]
MemoryDenyWriteExecute=false
```

```sh
echo 'MQTTD_RULES_JQ=1' | sudo tee -a /etc/mqttd/mqttd.env
sudo systemctl restart mqttd       # rules.jq is read at startup; a reload does not apply it
systemctl show mqttd -p MemoryDenyWriteExecute      # MemoryDenyWriteExecute=no
```

In a container the switch is the environment variable: `MQTTD_RULES_JQ: "1"` beside
`MQTTD_RULES_FILE` in the Compose overlay or the chart's `extraEnv`
([Shipping the rules file](#shipping-the-rules-file)).

To see what a host allows before any rule depends on it, run `mqttd --check-config` with
the switch on, **under the settings the broker itself runs under** (the service's unit
properties, the pod's security context). It prints one of two lines after `config OK` and
exits 0 either way, because the configuration is valid on both hosts:

> `rules.jq is on: this host allows compiled code (jq module sha256 728129fa…)`

> ``warning: rules.jq is on, but the WebAssembly compiler cannot run on this host (it needs memory it may map executable): unable to make memory executable: failed to make memory executable: Permission denied (os error 13). A rules file that calls jq will not load here: under systemd set `MemoryDenyWriteExecute=false` for the service (`systemctl edit mqttd`), or lift the seccomp or SELinux rule that forbids executable memory``

With `jq` on and the host still forbidding it, a rules file that calls `jq` **fails to
load**: at boot (the broker does not start), on a reload and through the admin API (the
running rules stay), and in `--check-rules`, with

> ``rules INVALID (rules.toml): rule `shape`: jq is not available: the WebAssembly compiler cannot run on this host (it needs memory it may map executable): … Compiled code needs memory the process may map executable: under systemd set `MemoryDenyWriteExecute=false` for the service (`systemctl edit mqttd`), or lift the seccomp or SELinux rule that forbids it; see RULES.md``

Nothing crashes, and rules that do not call `jq` load as before. CI runs the broker under
the shipped unit's hardening properties with `systemd-run` and requires exactly these
messages, and requires the same rules to load and run once `MemoryDenyWriteExecute` is
`false` (the `wasm sandbox` job).

A broker with `jq` off, or with no rule that calls it, creates nothing of this: no
compiler run, no extra thread, no fault handler, no executable page.

**What is EMQX's, exactly** (EMQX 6.3.1 is the oracle): the program must be a string; an
input that is a string is read by jq as JSON text and any other value is encoded first
(a missing field is the text `undefined`, as in EMQX); every output is returned, in
order, and outputs before an error are gone with it; program and input end at their first
NUL; integers of any size and floats come back as jq printed them. An error fails the
rule with EMQX's tag and text (`jq_err_compile`, `jq_err_parse`, `jq_err_process`,
`timeout`). The third argument is a whole number of milliseconds, zero or more; anything
else fails the rule with EMQX's `bad_timeout_val` (`'infinity'` included: a rule cannot
write EMQX's atom). The timeout does not cover compiling a program, as in EMQX.

Three of these surprise people, here as in EMQX:

- **A string input is parsed, not passed.** `jq('.', payload.name)` with the name `kim`
  fails with `jq_err_parse`, because `kim` is not JSON. Pass the whole payload and select
  inside the program (`jq('.name', payload)`), or encode the string first
  (`jq('.', json_encode(payload.name))`).
- **`first()` of no output fails the rule** (`first(): first([]) is undefined`). A
  program that may produce nothing needs an alternative inside it: `(…) // null`.
- **The program and the timeout may come from the message**:
  `jq(payload.program, payload.data, payload.ms)` is legal. Whoever may publish to that
  rule's topics then chooses what runs and for how long, within the limits below. Write
  programs as literals unless you mean to offer that.

**Writing a program in a rules file.** A program sits in a rule SQL string, which is
single-quoted and has no escape for a quote, inside a TOML string. Use a TOML literal
string (`'''…'''`) for `sql`, so that jq's own `"`, `\(…)` and `$name` need no escaping,
and write a single quote inside a program as `\u0027` in a jq string:

```toml
[rules.label]
sql = '''
SELECT first(jq('"\(.site)\u0027s reading: \(.temp)"', payload)) AS label, topic(2) AS device
FROM "sensors/+/data"
'''
actions = [{ function = "republish", args = { topic = "labels/${device}", payload = "${label}" } }]
```

A literal program is compiled when the rules are loaded. One that does not compile is a
load **warning**, not an error, because EMQX accepts such a rule too: every call then
fails the rule with `jq_err_compile`. `mqttd --check-rules` prints the warning.

#### Limits of jq, and what happens at each

Every limit is an evaluation error like any other:
the rule fails for this message, the message itself is routed as usual, and the failure
is counted by kind in `mqttd_rule_function_errors_total{function="jq",kind}` and
reported with its text in the log, the rule's last error and the trace. A limit never
turns into "no result", so a `WHERE` is never passed because a call was cut off.

| Limit | Value | The rule's error | `kind` |
|---|---|---|---|
| Time | `jq/2`: `rules.jq_default_timeout_ms`. `jq/3`: its third argument. Either way at most the broker's ceiling, `rules.function_max_ms` (10 s unless set): a `jq/3` that asks for more, or for a timeout that never comes (2^63 ms and above), runs under the ceiling. A call always gets one millisecond, so a timeout of `0` still runs what is quick, as in EMQX | `jq(): timeout: jq program canceled as it took too long time to execute (timeout set to 50 ms)` (EMQX's text). The number is what the call ran under: the ceiling's, where the ceiling cut it | `timeout` |
| Compiling a program | 30 s per program; outside the timeout above, as in EMQX, but inside the ceiling: a call that has to compile its program first ends at `rules.function_max_ms` all the same. One compilation takes about a millisecond | `jq(): sandbox_limit (compile_timeout): jq stopped: compiling the program took longer than 30000 ms`, or `… compiling the program ran into the 200 ms one call may take` | `compile_timeout` |
| Memory | 64 MiB per instance, which is per call: one call runs in one instance | `jq(): sandbox_limit (memory): jq stopped: the module reached its memory limit` | `memory` |
| Output | What is left of the message's 1 MiB build budget, which all function calls of one message share. A call's output is charged whole, so `jq('.', payload)` on a 600 KB payload passes once in a statement and fails the second time | `jq(): sandbox_limit (output): jq output is larger than the limit` | `output` |
| Stack | 4 MiB of call stack, and 1 MiB of C stack inside the module's memory. `reduce range(20000) as $i (null; [.]) \| 1`, which ends an EMQX 6.3.1 node, returns `[1]`; at 300,000 deep the call fails | `jq(): sandbox_limit (stack): …`, or, when it is the C stack that runs out, `jq(): jq_err_system: the module trapped: … out of bounds memory access` | `stack`, `trap` |

After a timeout, a memory or stack error, or a trap, the call is stopped where it is, the
instance is dropped and the next call gets a new one (EMQX asks a timed-out program to
stop and keeps its instance; the runtime this broker uses lets nothing change a module's
memory in the middle of a call, so the program cannot be asked), counted in
`mqttd_rule_module_instances_replaced_total{module="jq"}`. The call that follows a dropped instance pays for a new instance and for compiling its program
again, about a millisecond together.

The other kinds are jq's own answers, not limits: `compile`, `parse`, `process` and
`system` (EMQX's tags), `argument` (a program that is not a string, a bad timeout) and
`decode` (an output the rule engine's JSON reader refuses, such as `1E+1000`, as in
EMQX).

**What differs from EMQX:**

| | EMQX | mqttd |
|---|---|---|
| Switch | Always on | Off unless `rules.jq = true` |
| `$ENV`, `env` | The broker's whole environment | Empty unless a variable is listed in `rules.jq_env`: a program can come from a payload, and its output can be republished. A ported rule that reads `$ENV.X` gets `null` until `X` is listed |
| Memory | Unbounded: a program can take the node's memory | 64 MiB per call; the rule fails |
| Output | Unbounded | What is left of the message's 1 MiB build budget, which every function call of the message shares; the output of each call is charged to it |
| Stack | The NIF's C stack: `reduce range(20000) as $i (null; [.])` ends an EMQX 6.3.1 node | 4 MiB; that program returns its result, and a deeper one fails the rule |
| Compiling a program | Unbounded | 5 s per program (one takes about a millisecond) |
| The timeout | Seen only between two steps of a program: one long regex match is never stopped | Always stops the call |
| The longest a call may run | Whatever `jq/3`'s third argument says, which may come from a payload: any number of milliseconds below 2^64, and from 2^63 a timer that never fires | `rules.function_max_ms`, 10 s unless set. A `jq/3` that asks for more runs under the ceiling and, if cut there, fails with EMQX's `timeout` naming the ceiling. Only a call that would have run longer than the ceiling can tell. What EMQX answers for a bad third argument (`bad_timeout_val`, `{badmatch,{error,badarg}}`) is the same |
| A wrong number of arguments | Fails the rule on each message | Fails the load |
| Transcendental functions | glibc's | musl's: of 135 probed values, 18 differ in the last one or two digits (`tgamma`, `cbrt`, `exp10`, `j0`, `lgamma`, `y0`, `log10`, `tan`). `pow`, `sqrt`, `sin`, `cos`, `exp`, `log`, `atan`, the rounding functions and all arithmetic gave the same digits |
| `strptime` with `%z` | Parses the offset | Fails the rule (`jq_err_process: … does not match format …`) |
| `strftime("%Z")` of a UTC time | `GMT` | `UTC` |
| `now`, `localtime`, `mktime` | The node's clock and time zone | The node's clock, in UTC |
| Compiled programs kept | 500 per scheduler thread | 32 per instance, the most recently used; only the cost of a program taken from a payload can show it |

Of 285 programs and inputs run on EMQX 6.3.1, 278 give the same bytes here; the rest are
the transcendental and the two time-format rows and the program that ends the EMQX node.

#### What jq costs

Measured on an Apple M1 Pro, release build, one thread, unless a row names
another host ([ADR 0086](adr/0086-wasm-rule-functions.md), §3 to §8, with the method):

| | Cost | When |
|---|---|---|
| One call, 1 KB payload | 27 to 102 µs, for six programs from `.a.b` to a regular-expression `select` over an array: 1.9 to 3.1 times native jq, which is what EMQX runs. One core evaluates ten to thirty-five thousand such messages a second | Every call, on the publisher's connection task |
| One call, 100 KB payload | 2.6 to 10.8 ms for the same programs | Every call |
| The same work in rule SQL | 1.4 to 1.8 µs for a `WHERE` and a republish on a small payload ([Performance](#performance)) | |
| Compiling the module | 0.56 s; about 0.8 s on Linux arm64 and on GitHub's amd64 runner. The broker logs it with the time it took: `rules: the rules call jq; its WebAssembly module is compiled (once per process, ADR 0086) took_ms=…` | Once per process, by the first load of rules that call `jq` (boot, a reload, an admin API write, `--check-rules`, `--rule-test`), on the thread doing that load |
| Compiling a program | About 1 ms | Literal programs: when the rules are loaded. A program from a payload: on its first use in each instance |
| A new instance | 52 µs | When the rules are loaded, and after a call that was stopped |
| Memory, once | 7 MiB on Linux arm64 with musl's allocator, 28 MiB with glibc on GitHub's amd64 runner, 42 MiB on macOS: the machine code and what the allocator keeps of the compiler's working memory. Measured with the sandbox crate's own program, not the broker | From the first load on |
| Memory, per instance | 3.4 to 3.8 MiB of linear memory, of which about 1.1 MiB is resident on Linux (1.5 MiB on macOS). The broker keeps one warm instance per runtime worker thread (per core, by default). A 100 KB payload leaves an instance at 5.4 to 6.3 MiB; an instance never shrinks, and one grown past 16 MiB is dropped after its call | While rules that call `jq` are loaded |
| Address space | 4 GiB and a guard region reserved per instance. It is address space, not memory, but a process limited by `ulimit -v` or systemd's `LimitAS=` has to allow for it | Per instance |
| Binary size | A static, stripped `aarch64-unknown-linux-musl` release `mqttd` built from this tree: 16.9 MB without the `jq` cargo feature, 24.3 MB with it, the 985 kB module included. On x86_64 the runtime's share is about 3 MB larger (ADR 0086 §8, measured on the sandbox alone) | |

#### Long jq calls

A rule is evaluated on its publisher's connection task. A `jq` call that
is still running after one millisecond is suspended once and continued with the worker
thread's other connections handed to another thread, so a call that runs long holds its
own publisher's connection for that time and nobody else's: a QoS 1 publisher waits for
its PUBACK, and its next packets wait behind it. Measured with one worker thread: while
one connection's `jq` ran into the ten-second timeout, another completed 6,974 QoS 1
publishes, median 152 µs, slowest 6.2 ms (Apple M1 Pro, debug build).

**No call runs longer than the ceiling, `rules.function_max_ms`** (10 s unless set):
not a `jq/2`, not a `jq/3` whatever timeout it names, not a module's function. A rule
such as `jq(payload.program, payload.data, payload.ms)` is legal, as in EMQX, and there
the publisher chooses how long the node works on one message; here the publisher's
number is honoured up to the ceiling and no further. The ceiling is on the whole call:
compiling a program the instance has not seen and making an instance for the call are
inside it. A call ends within a few milliseconds of the ceiling (under 50 ms at the very
most: each of the handful of steps a call consists of may finish what it is doing).

**There is no cap on how many calls run long at once**, and that is a decision: the
bound is on the time each may take, not on their number
([ADR 0086](adr/0086-wasm-rule-functions.md#2026-10-11--a-ceiling-on-how-long-any-one-call-may-run-rulesfunction_max_ms)).
Each long call occupies a thread, up to the runtime's limit on blocking threads
(tokio's default of 512; mqttd does not change it), and an instance of up to 64 MiB
(a module's: its `memory_mib`), beyond the warm ones. A publisher runs one call at a
time. So the worst case is

    calls running long at once × memory per call, each held for at most the ceiling

where the first factor is at most the number of connections publishing to such a rule
at the same moment, and at most 512. With everything at its default and jq programs that
fill their memory, that is 512 × 64 MiB = 32 GiB, each call for up to 10 s. The ceiling
does not lower that peak. It bounds what one message can buy: at 10 s, a publisher holds
a thread and an instance with one message every ten seconds; at `function_max_ms = 100`
it has to send ten a second to that rule for as long as it wants them held, which is a
rate your ACL, your connection limits and your monitoring can see, and everything is
released a tenth of a second after it stops. What keeps the product small is yours to
set:

- the ceiling, at what your slowest program or function needs, with room (and
  `rules.jq_default_timeout_ms` with it);
- a module's `memory_mib`; for `jq`, programs written in the rules file and not taken
  from payloads;
- the ACL on the topics such rules select, and how many connections may exist;
- a memory limit on the service (the shipped unit's `MemoryMax`, a container limit),
  which is the only bound on the product itself.

A Will's rules run on a task of their own while the loaded rules call `jq`. Message
events about clients that are not connected are evaluated by one task, so a long call in
such a rule delays the events queued behind it and nothing else.

#### jq metrics

On `/metrics`:

| Series | Meaning |
|---|---|
| `mqttd_rule_function_calls_total{function="jq"}` | Calls. Live evaluations only: dry runs are not counted |
| `mqttd_rule_function_errors_total{function="jq",kind}` | Failed calls, by the kinds above. Each is also its rule's failure in `mqttd_rule_evaluations_total{result="failed"}` |
| `mqttd_rule_function_seconds_total{function="jq"}` | Time spent in calls; part of the calling rule's `mqttd_rule_eval_seconds_total` |
| `mqttd_rule_module_instances{module="jq"}` | Instances held, waiting or in a call. More than the number of worker threads means calls are running long at once |
| `mqttd_rule_module_memory_bytes{module="jq"}` | Their linear memory, as of each one's last call |
| `mqttd_rule_module_instances_replaced_total{module="jq"}` | Instances given up: stopped at a limit, or grown too large to keep |

```promql
# Mean time of a jq call. Tens of microseconds is normal; milliseconds means large payloads or a slow program.
rate(mqttd_rule_function_seconds_total{function="jq"}[5m]) / rate(mqttd_rule_function_calls_total{function="jq"}[5m])
# Calls stopped by a limit: a program or a payload is larger than you planned for.
sum by (kind) (rate(mqttd_rule_function_errors_total{function="jq",kind=~"timeout|memory|output|stack|trap|compile_timeout"}[5m])) > 0
```

A failed call is also its rule's failure, with its text, in the log, the statistics and
the trace ([Watch a running rule](#watch-a-running-rule)).

**In a cluster** the switch is per node, like the rules file. Set it, and whatever the
host needs, on every node before any rules file calls `jq`: a node with it off refuses
the file its neighbours load. At boot that node does not start; on a reload it keeps its
old rules, and `mqttd_rules_info{checksum}` and `summary.same_rules` of
`mqttd --admin cluster --json` show the difference ([Operating rules](#operating-rules)).
The same module is in every release binary, so the same program gives the same bytes on
every node and every platform.

**Builds.** Release binaries and images carry the jq module. A build from source carries
it when `crates/mqtt-wasm-sandbox/jq-module/jq.wasm` exists when it is built
(`crates/mqtt-wasm-sandbox/jq-module/build.sh` builds it, with zig 0.16.0; an image built
from a checkout carries it if the file was there when `docker build` ran); without it the
build is whole, and `rules.jq = true` then says that this build has no jq.
`cargo build --no-default-features` leaves the WebAssembly runtime out altogether:
`rules.jq = true` then answers ``this mqttd was built without jq (the `jq` cargo feature is off)``, and a `[functions.<name>]` table does not load ([HARDENING.md](HARDENING.md)).

### Your own functions: `[functions.<name>]`

A rules file can add functions of your own, supplied as WebAssembly modules and run in
the sandbox `jq` runs in ([ADR 0086](adr/0086-wasm-rule-functions.md) D9). **This is an
mqttd extension: EMQX has nothing like it, and a rules file that uses it does not load
there.** A module is declared by a table beside the rules:

```toml
[functions.geo]                  # the module's name here: a lower-case letter, then letters, digits, `_`
wasm = "plugins/geo.wasm"        # under the directory of the rules file
sha256 = "88aa6c6d…"             # the file's SHA-256, 64 hex digits: any other content fails the load
functions = ["geo_distance", "geo_within"]   # the functions rules may call, among those the module describes
timeout_ms = 50                  # how long one call may run; default 100, at most the broker's rules.function_max_ms
memory_mib = 16                  # the most memory one instance may hold; default 16, at most 64
clock = false                    # true: the module reads the wall clock; false: every clock reads 0
env = []                         # environment variables the module sees; see below
fresh_instance = false           # true: every call gets a new instance, and no state survives a call
```

`wasm`, `sha256` and `functions` are required. A rule then calls a function like any other:

```sql
SELECT geo_distance(payload.lat, payload.lon, 55.6761, 12.5683) AS metres
FROM "trackers/+/position"
WHERE geo_within(payload.lat, payload.lon, 55.6761, 12.5683, 5000)
```

Declaring a module is what switches it on: there is no key for it in the broker's
configuration, and `rules.jq` does not have to be set. A broker whose rules file declares
none creates nothing of the WebAssembly runtime. A module needs from the host what `jq`
needs, memory the process may map executable
([What jq needs from the host](#what-jq-needs-from-the-host), which holds for a module
word for word): under the shipped systemd unit, `MemoryDenyWriteExecute=false`; in the
container image and under the Helm chart's security context, nothing.

**When to write one.** In this order:

1. **Rule SQL**, whenever it can say it. It costs a microsecond or two and needs nothing
   from the host.
2. **`jq`**, for reshaping and aggregating JSON that rule SQL cannot express. Nothing to
   build or to place on the nodes; tens of microseconds a call, and it reads its input as
   JSON text every time.
3. **A module**, for what neither does, or does too slowly: a computation over bytes
   that are not JSON (a checksum, a vendor's binary frame), arithmetic jq makes awkward
   (the distance between two coordinates), a function called on every message of a busy
   topic. The two worked examples are one of each kind. A module is code you build, pin,
   place on every node and keep building: it is the last resort, not the first.

A module computes from its arguments and nothing else. It cannot look anything up,
keep state the rules can rely on (an instance may be replaced at any call), publish, or
reach a file or a socket; a function that needs one of those is not a rule function
([What rules cannot do](RULES-COOKBOOK.md#what-rules-cannot-do)).

**What is checked when the rules are loaded**, at boot, on a reload, through the admin
API and in `mqttd --check-rules`. Each is a load error with its reason, and the running
rules stay:

| Check | The error |
|---|---|
| The file has the pinned hash | ``functions `geo`: wasm = "plugins/geo.wasm": the file does not have the sha256 the table pins (…); `sha256sum` prints the file's`` |
| It exports the function ABI | `the module does not export the function ABI: …` |
| It speaks this broker's ABI version | `the module speaks ABI version 2, this host 1` |
| It imports nothing but what the sandbox provides | `the module imports env.system, which is not provided` |
| It describes every function the table names | ``the module does not provide `geo_area` (it describes: geo_distance, geo_within)`` |
| No function has a built-in function's name, or the name of any function of EMQX's rule engine (those mqttd refuses included) | ``a module cannot provide `upper`: a built-in function has that name, and a module must not change what a rule written for EMQX means`` |
| The path stays under the rules file's directory | ``a module is named by a relative path under the rules file's directory, without `..` ``; `a symlink leads out of the rules file's directory` |

The file is read and compared with its hash on every load, so a file replaced on disk
under an unchanged rules file fails the next reload. A rule that calls a function with a
number of arguments the module does not describe fails the load too, as for a built-in
function. A file declares at most 16 modules, each at most 16 MiB.

**Who may name a file.** A module is code, so where it may come from is fixed: only from
under the directory of the configured rules file, by a relative path of plain names that
ends in `.wasm`, wherever the rules text came from. A rules writer of the admin API
(`[rules] admin_writers`), and an operator checking or dry-running rules text, can
therefore name only a file you placed in that directory, and only by a hash they already
know: the error for a wrong hash does not say what the file's hash is. Keep the module
files owned by another user than the broker's and not writable by it. A module's
environment is held the same way. A table's `env` may name only variables the broker's own
configuration lists:

| Key | Environment | Default | |
|---|---|---|---|
| `rules.functions_env` | `MQTTD_RULES_FUNCTIONS_ENV` (`,`-separated) | empty | The environment variables a module may be shown. Read at startup. |

**What a module can and cannot do.** It computes: its functions take values and return a
value. It has one memory of its own and no way to name anything outside it: no file, no
socket, no randomness, no other function, nothing of the broker or of another module. It
reads the clock only with `clock = true` and sees only the environment variables its
table lists. A fault in it fails the rule, never the broker. It can keep state in its
memory between calls, and the same instance serves many messages; use
`fresh_instance = true` where that must not happen (an instantiation per call: 52 µs for the jq module). All of this
rests on the WebAssembly runtime and its compiler being sound; a module is code you
vouch for, pinned by its hash.

**Limits.** Each is an evaluation error: the rule fails for this message, counted by
kind, and the message is still routed.

| Limit | Value | The error, counted as |
|---|---|---|
| Time | `timeout_ms` per call, at most the broker's ceiling `rules.function_max_ms` (10000 unless set): a table that asks for more does not load, and the error names both. A table that does not say gets 100 ms, or the ceiling where that is lower. The whole call is under it, an instance made for it included | `sandbox_limit (timeout): the call ran past its 50 ms …`, `timeout` |
| Memory | `memory_mib` per instance | `sandbox_limit (memory): …`, `memory` |
| Output | what is left of the message's 1 MiB build budget; each call's result is charged to it whole | `sandbox_limit (output): …`, `output` |
| Stack | 4 MiB of call stack | `sandbox_limit (stack): …`, `stack` |
| The function's own refusal | any status but 0 | `status 1: <the module's message>`, `module` |
| A trap, or a broken reply | | `the module trapped: …`, `trap` |

A call that runs for more than a millisecond holds its own publisher's connection and
nobody else's, as for `jq`, and as for `jq` nothing caps how many such calls run at once:
each holds a thread and an instance of up to `memory_mib`, for at most its `timeout_ms`
([Long jq calls](#long-jq-calls), which has the arithmetic). Keep `timeout_ms` and
`memory_mib` at what the function needs; the defaults (100 ms, 16 MiB) are already far
below the ceilings (`rules.function_max_ms`, 10 s unless set; 64 MiB).

The series are `jq`'s, with the function's and the module's
names: `mqttd_rule_function_calls_total{function}`,
`mqttd_rule_function_errors_total{function,kind}`,
`mqttd_rule_function_seconds_total{function}`, and per module
`mqttd_rule_module_instances{module}`, `mqttd_rule_module_memory_bytes{module}` and
`mqttd_rule_module_instances_replaced_total{module}`.

**Changing a module while the broker runs.** Put the new file beside the old one, change
`wasm` and `sha256` in the rules file, and reload (or write the rules through the admin
API). The new module is loaded beside the running one; messages evaluated from then on
call it, and a call that is in flight finishes on the module it started on, which is let
go when the last such call has returned. A table that did not change keeps its loaded
module and its warm instances. `mqttd --admin rules` lists each module under the rules:
its version and hash, its functions, its limits, and its instances with the memory they
hold (`GET /admin/v1/rules`, `modules[]`; the module's bytes are never served).
`mqttd --check-rules` lists what it loaded, and `mqttd --rule-test` runs a statement with
the functions the configured rules file (`rules.file`) declares.

**In a cluster** rules are a per-node file, and so are modules: place the same file on
every node. The hash in the rules file is what makes that checkable: a node holding
another file under the same name does not load the rules, and
[the rules digest](#operating-rules) covers the table.

**Who can make the broker run what.** Stated once, in one place:

- **You**, by placing a file in the rules file's directory and pinning it in the rules
  file. A module is code you vouch for, as you vouch for the rules.
- **A rules writer of the admin API** (`[rules] admin_writers`), and **any operator of the
  admin API** through a `check` or a `test` of rules text: a module you placed there,
  whose SHA-256 they already know, under the names it describes, with limits up to the
  ceilings above and the environment variables `rules.functions_env` lists. Not a file of
  their own: the API writes no module, and reads none from anywhere else.
- **A publisher**: the arguments of the calls your rules make, never the code.
- **Nobody**, through the peer bus: rules and modules do not travel between nodes.

What stands behind "runs in the sandbox" is the WebAssembly runtime and its compiler:
[THREAT-MODEL.md](THREAT-MODEL.md#rule-functions-in-the-webassembly-sandbox-adr-0086) says
what is mitigated and what is left.

**Writing one.** The ABI is six exports and one frame format. A module exports its
linear memory as `memory`, and:

| Export | What the broker does with it |
|---|---|
| `mqttd_abi_version() -> u32` | Must return `1`; anything else fails the load |
| `mqttd_alloc(len: u32) -> address` | Asks for `len` bytes to write the call's name and arguments into. `0` fails the call (counted as `memory`) |
| `mqttd_free(address)` | Gives back what `mqttd_alloc` returned, and each result once it has been read |
| `mqttd_describe(ret)` | Called once at load. The module leaves JSON at `ret`: `{"module":"geo","version":"0.1.0","functions":[{"name":"geo_distance","min_args":4,"max_args":4}]}`. Unknown keys are ignored. The arities are what a rule's call is checked against when the rules are loaded |
| `mqttd_call(name, name_len, args, args_len, max_out, ret) -> status` | One call of the function `name`. Status `0`: the result at `ret` is the value. Any other status fails the rule, with the bytes at `ret` as its message (counted as `module`). A result longer than `max_out` bytes is refused unread (counted as `output`) |
| `mqttd_cancel_slot() -> address` | Optional, and not used: a module may export it, and the broker neither calls it nor reads or writes what it points at. A call still running at its deadline is stopped there and its instance dropped, with or without the export. (Until wasmtime 50 the broker set the stop flag the slot named at the deadline; the runtime no longer lets the host change a module's memory in the middle of a call.) |

`ret` is the address of two little-endian `u32`: the module writes there the address and
the length of the bytes it answers with, and the broker reads them and frees them with
`mqttd_free`. `_initialize`, when exported (a C or Rust reactor has it), is run once per
instance.

The argument frame at `args` is a `u32` count, then for each argument one tag byte, a
`u32` length and that many bytes, all integers little-endian. The tag says how the value
crossed:

| Tag | The value | Its bytes |
|---|---|---|
| `b` | A string or a payload | As they are, UTF-8 or not |
| `j` | Anything else: a number, a boolean, an array, a map, a missing value | The JSON text the rule engine writes, so an integer of any size and a float both arrive exact (`1` and `1.0` stay different) |

A result is one value in the same form, a tag byte and then the bytes: `b` and the bytes
of a string, or `j` and JSON text, which is read with the rule engine's own reader.

Argument types are not declared: a function checks what it was given and refuses what it
cannot use with a status and a message, as `geo_distance` does for a latitude of 91
(`geo_distance(): status 1: a latitude is from -90 to 90, got 91`). A module may use the
WebAssembly features a C compiler needs for `wasm32-wasi` (bulk memory, multi-value, sign
extension, non-trapping conversions, mutable globals) and no others: no SIMD, no threads,
no tail calls; `build.sh` holds the compiler flags that keep to them.

[`examples/rule-plugins`](../examples/rule-plugins/) has two worked examples with the ABI
written out, one in Rust (no dependencies, built for `wasm32-unknown-unknown`) and one in
C (built with `zig cc -target wasm32-wasi`), and the script that builds them:

```sh
examples/rule-plugins/build.sh        # out/geo.wasm, out/telemetry.wasm, and each one's sha256
```

A C module may link its C library: the sixteen WASI functions wasi-libc calls are
provided, and none of them reaches a file or a socket. A build without the WebAssembly
runtime (`cargo build --no-default-features`) cannot load a module and says so.

### State: what a rule remembers

A rule sees one message at a time. The state functions let it keep small values between
messages, in a store inside the broker that only rules read and write
([ADR 0085](adr/0085-rule-state-store.md)). That is what these need:

| You want | Use | Recipe |
|---|---|---|
| "Above 30 **for five minutes**", not on the first hot reading | `kv_held` | [18](RULES-COOKBOOK.md#18-hot-for-five-minutes) |
| "Only when the value **changed**" | `kv_changed` | [19](RULES-COOKBOOK.md#19-forward-a-value-only-when-it-changes) |
| "More than N **in this hour**", a quota | `kv_incr`, with an idempotency key | [20](RULES-COOKBOOK.md#20-a-quota-and-the-billing-record-beside-it) |
| "**Nothing** from this device for ten minutes" | a key with a TTL, and `$events/state/expired` | [17](RULES-COOKBOOK.md#17-silent-for-ten-minutes) |
| "How many **distinct** devices this hour" | `kv_hll_add` | [21](RULES-COOKBOOK.md#21-count-distinct-devices) |
| A value **another topic** delivered earlier | `kv_set` in one rule, `kv_get` in another | [22](RULES-COOKBOOK.md#22-enrich-with-the-last-known-value) |
| A rule from EMQX that calls `kv_store_*` or `proc_dict_*` | it runs as it is | [23](RULES-COOKBOOK.md#23-a-rule-from-emqx-that-uses-kv_store) |

Four things to know before anything else:

- **State is experimental in this release.** It stays so until it is durable (a
  snapshot to disk, then `strong` consistency; ADR 0085 T10 and T9). A file that uses
  it loads with a warning saying so, and the state functions, `[state.<name>]` and the
  state admin routes may still change in a minor release.
- **State is in memory.** A node that restarts has none. A namespace declared
  `consistency = "eventual"` is held by every node of the cluster and given back to a
  restarted node by the others; if every node stops at once it is gone. No backup
  carries it. It makes decisions; it is [not a ledger](#state-is-not-a-system-of-record).
- **A state call in `SELECT` runs for every message the `FROM` selects**, whether or not
  the `WHERE` then passes. That is EMQX's evaluation order, and it is what makes
  `kv_held` and `kv_changed` work ([When a state call runs](#when-a-state-call-runs)).
- **Using it is the switch.** A rules file that declares no namespace and calls no state
  function holds no store, runs no task and sends nothing to its peers. The broker's
  `rules.state_max_bytes` (256 MiB unless set) is the ceiling on all of it; `0` switches
  state off ([Bounds and errors](#bounds-and-errors)).

In this section: [declaring a namespace](#declaring-a-namespace) ·
[the functions](#the-state-functions) · [types](#types-and-how-copies-merge) ·
[`local` and `eventual`](#local-and-eventual-one-node-or-every-node) ·
[when a call runs](#when-a-state-call-runs) ·
[counting a message once](#counting-a-message-once) ·
[expiry and its event](#when-a-key-expires-eventsstateexpired) ·
[EMQX's `kv_store_*` and `proc_dict_*`](#emqxs-own-kv_store_-and-proc_dict_) ·
[bounds and errors](#bounds-and-errors) ·
[not a system of record](#state-is-not-a-system-of-record) ·
[testing](#testing-a-rule-that-keeps-state) · [cost](#what-state-costs) ·
[watching and managing it](#watching-and-managing-state).

There are three families of functions, and **they do not share keys**: mqttd's own
`kv_*`, described first, and EMQX's `kv_store_*` and `proc_dict_*`, for rules moved from
EMQX. `kv_get('x')` does not read what `kv_store_put('x', …)` or `proc_dict_put('x', …)`
wrote. `mqttd --check-rules` warns about a file that calls both of the first two:

```text
warning: the file calls both EMQX's kv_store_* functions and mqttd's kv_* functions: they do not share keys (kv_get does not read what kv_store_put wrote)
```

#### Declaring a namespace

`kv_*` keys live in a **namespace**. A rule uses exactly one:

- **Its own**, when the rule has no `state` key. It is called `rule:<id>` wherever a
  namespace is named (metrics, the admin API, the expiry event), and no other rule can
  reach it, so two rules cannot overwrite each other's keys by accident.
- **A declared one**, which the rule names with `state = "<name>"`. Rules share state
  only this way: every rule that names the namespace reads and writes the same keys.

```toml
[state.fleet]              # a lower-case letter, then up to 63 lower-case letters, digits or `_`
consistency = "eventual"   # every node of the cluster holds it; the default is "local"
max_keys = 50000
max_bytes = "32MiB"
default_ttl = "1h"
max_ttl = "7d"
eviction = "fail"
tombstone_window = "1h"
dedupe_window = "5m"

[rules.count_reports]
state = "fleet"
sql = 'SELECT clientid, kv_incr(clientid) AS reports FROM "reports/#"'
actions = [{ function = "console" }]
```

Every key of the table is optional:

| Key | Default | Range | |
|---|---|---|---|
| `consistency` | `"local"` | `"local"`, `"eventual"` | `local`: each node has keys of its own. `eventual`: every node holds the namespace and the copies converge ([below](#local-and-eventual-one-node-or-every-node)). `"strong"` is refused at load: it is a later phase |
| `max_keys` | 100,000 | 1 to 1,000,000 | The most keys it holds. In an `eventual` namespace deleted keys count until their `tombstone_window` is over; remembered idempotency keys and keys whose expiry event has not been raised count too |
| `max_bytes` | `"64MiB"` | 1 byte to `rules.state_max_bytes` | The most bytes it holds, as the store accounts them ([Bounds](#bounds-and-errors)). A number of bytes, or text with `B`, `KiB`, `MiB`, `GiB`. Whichever of the two bounds is reached first refuses |
| `default_ttl` | `"24h"` | 1 second to `max_ttl` | How long a new key lives when the call that creates it names no TTL. Every `kv_*` key expires: there is no "never" |
| `max_ttl` | `"30d"` | 1 second to 30 days | The longest TTL a call may name. A `max_ttl` below 24 hours needs a `default_ttl` of its own |
| `eviction` | `"fail"` | `"fail"`, `"lru"` | What a new key meets in a full namespace: `fail` refuses it (`namespace_full`); `lru` removes the least recently used key to make room (a read is a use). `lru` is for `local` namespaces only |
| `tombstone_window` | `"1h"` | 1 second to 30 days | `eventual` only: how long a deleted key is remembered, so that a node that was cut off cannot bring it back |
| `dedupe_window` | `"5m"` | 1 second to 1 hour, and at most `max_ttl` | How long `kv_incr` remembers an [idempotency key](#counting-a-message-once) |

A duration is a whole number of seconds or text with `s`, `m`, `h` or `d` (`"90s"`,
`"10m"`). Two names are reserved. **`[state.default]`** sets the bounds of the rules' own
namespaces (and may make them `eventual`). **`[state.kv_store]`** sets `max_keys`,
`max_bytes` and `eviction` of EMQX's table, which is always `local` and has no expiry.
A file declares at most 64 other namespaces. An unknown key, a name that is not a
namespace's, and a `state` key that names nothing are load errors, each naming the
table or the rule:

```text
rules INVALID (rules.toml): rule `a`: state = "nope": the file declares no [state.nope]
rules INVALID (rules.toml): rules file: [state.x]: eviction = "lru" is for a "local" namespace: a key evicted on one node of an "eventual" one would come back from the others
rules INVALID (rules.toml): rules file: [state.x]: consistency = "strong" is not available: it is a later phase (ADR 0085 D5); use "local" or "eventual"
```

**The namespace is never read out of a key.** A key is the whole string the rule builds,
and keys are built from client ids, topic levels and payload fields; a key that could
name its namespace would let a publisher choose it.

**Across a reload**, a namespace that is still declared, and the namespace of a rule
that kept its id, keeps its keys. Changed bounds apply at once: lowering `max_keys`
evicts nothing, it refuses new keys until the count is below it. A namespace that is no
longer declared, and the namespace of a rule that is gone or renamed, is **dropped with
its keys**, without an expiry event. A namespace cannot change its `consistency` while
rules hold it: the reload is refused; declare a new namespace.

`PUT /admin/v1/rule`, which writes one rule, keeps a rule's `state` key and cannot set
or change one, and it never touches a `[state.<name>]` table. A rule added that way has
a namespace of its own. To declare a namespace, or to move a rule to one, write the
whole file ([ADMIN-API.md](ADMIN-API.md#put-adminv1rule-delete-adminv1rule)).

#### The state functions

mqttd's own. EMQX has no function of these names, so a rule that calls one does not
load there, and a [module](#your-own-functions-functionsname) cannot take one of the
names.

| Function | Returns | Fails the rule with |
|---|---|---|
| `kv_get(key)` | the value, or `undefined` for no key. A counter reads as its count, a set as an array of its elements in a fixed order, a sketch as its estimate | `bad_key` |
| `kv_set(key, value[, ttl])` | `value` | `bad_key`, `bad_value`, `value_too_large`, `bad_ttl`, `wrong_type`, the room errors |
| `kv_set_once(key, value[, ttl])` | the value now held: `value`, or the one already there | as `kv_set` |
| `kv_incr(key[, by[, ttl[, idempotency_key]]])` | the count after. `by` is an integer of at most 64 bits, 1 unless given, and may be negative. With an [idempotency key](#counting-a-message-once), a message the namespace has already seen adds nothing | `bad_key`, `bad_value` (a `by` that is not an integer), `bad_ttl`, `bad_idempotency_key`, `wrong_type`, `refused` (the count would pass 64 bits; in an `eventual` namespace, a counter that already has 256 rows), the room errors |
| `kv_max(key, value[, ttl])`, `kv_min(key, value[, ttl])` | the larger (smaller) of `value` and the number held, which is what is stored | `bad_key`, `bad_value` (not a number), `bad_ttl`, `wrong_type`, the room errors |
| `kv_add(key, element[, ttl])` | the number of elements in the set after. An element the set holds changes nothing | `bad_key`, `bad_value`, `value_too_large` (an element over 256 bytes), `bad_ttl`, `wrong_type`, `refused` (the set holds 1,024 elements), the room errors |
| `kv_del(key)` | `true` when a value was there on this node, `false` otherwise | `bad_key` |
| `kv_ttl(key)` | whole seconds until the key expires, rounded up so that a key that is still held never reads `0`; `undefined` for no key | `bad_key` |
| `kv_held(key, condition[, ttl])` | how many whole seconds `condition` has been `true` without a break: `0` on the message that starts the run. It records when the condition first became true. On anything but the boolean `true` (`false`, `undefined`, a number) it deletes the key and returns `undefined` | `bad_key`, `bad_ttl`, `wrong_type`, the room errors |
| `kv_changed(key, value[, ttl])` | whether `value` differs from the one stored, storing it: `true` the first time | as `kv_set` |
| `kv_hll_add(key, value[, ttl])` | the estimate of how many distinct values the key has been given, this one included | as `kv_set` |
| `kv_hll_count(key)` | that estimate, or `0` for no key | `bad_key`, `wrong_type` |

"The room errors" are `namespace_full`, `store_full` and `brownout`, which only a call
that would create a key or make one larger can meet. Every error, with what triggers it
and its exact text, is under [Bounds and errors](#bounds-and-errors). A wrong number of
arguments fails the **load**, as for every function.

- **A key** is a string of 1 to 256 bytes that does not start with a NUL byte. Build it
  with a prefix that says what it is for: `'hot:' + clientid`. Anything else (a number,
  a missing payload field) fails the rule: write `str(payload.id)` for a number.
- **A value** is anything but `undefined`, at most 4 KiB as the rule engine writes it: a
  string or a binary as its bytes, anything else as JSON text. To remove a value, call
  `kv_del`. An integer of any size stays an integer and a float a float.
- **A TTL** is a whole number of seconds or a duration such as `'10m'` (`s`, `m`, `h`,
  `d`), at least one second and at most the namespace's `max_ttl`. **A call with a TTL
  sets the key's expiry to that long from now**, sooner or later than it was. A call
  without one gives a new key the namespace's `default_ttl` and leaves an existing key's
  expiry alone. So `kv_incr(k, 1, 60)` on every message is "no message for a minute
  resets the count", and `kv_incr(k)` after a first `kv_incr(k, 1, 60)` is "a count per
  minute, from the first message".
- **Equality is exact**, wherever values are compared (`kv_changed`, a set's elements, a
  sketch's values): `1` and `1.0` are two values, and so are `'on'` and `'ON'`; a string
  and a binary of the same bytes are one.

`kv_hll_add` counts distinct values without keeping them: a HyperLogLog sketch of 2^14
registers, at most 12 KiB however many values it is given, with a standard error of about
0.8% (a count of 100,000 is typically within 800; measured, at most 0.6% off over eight
sizes from 1,000 to 300,000). Small counts are exact in practice.

`kv_held` and `kv_changed` carry their own reset, and are meant to stand where every
message reaches them. "Above 30 for five minutes", and "only when the state flips":

```toml
[rules.hot_sensor]
sql = '''
SELECT clientid, payload.temp AS temp,
       kv_held('hot:' + clientid, payload.temp > 30, 3600) AS hot_for
FROM "sensors/+/data"
WHERE hot_for >= 300
'''
actions = [{ function = "republish", args = { topic = "alerts/hot", payload = "${.}" } }]

[rules.state_flip]
sql = '''
SELECT clientid, payload.state AS state
FROM "machines/+/status"
WHERE kv_changed('state:' + clientid, payload.state)
'''
actions = [{ function = "republish", args = { topic = "changes/state", payload = "${.}" } }]
```

#### Types, and how copies merge

A key has the **type** of the function that created it, until it is deleted or expires.
A function of another type on it fails the rule (`wrong_type`); `kv_get`, `kv_ttl` and
`kv_del` take a key of any type. The type is what the admin listing and the expiry event
show, and in an `eventual` namespace it decides what two nodes' copies of a key become
when they meet:

| Type | Created by | Two nodes' copies become |
|---|---|---|
| `lww` | `kv_set`, `kv_changed` | the later write, by a clock the nodes keep between them; of two writes at the same instant, one node's, the same on every node |
| `first` | `kv_set_once`, `kv_held` | the earlier write |
| `max`, `min` | `kv_max`, `kv_min` | the larger, the smaller |
| `sum` | `kv_incr` | the sum of what every node added and took away |
| `union` | `kv_add` | the union; past 1,024 elements, the first 1,024 in the set's order |
| `hll` | `kv_hll_add` | the sketch of everything any node saw |

`kv_held` writes a `first` key that holds a time, so `kv_held` on a key `kv_set_once`
wrote fails as `wrong_type` unless the value is such a time; give the two different
keys. Where two nodes create one key at the same moment with functions of different
types, every node ends with the same one (an `lww` write wins; among the others the one
later in the table) and refuses the other type's calls alike.

#### `local` and `eventual`: one node or every node

**`local`** (the default). The namespace is this node's alone. A call is one operation
on an in-memory map. A device that reconnects to another node finds none of its keys
there, and two nodes count the same key separately. On a single broker this is all you
need.

**`eventual`.** Every node of the cluster holds the whole namespace
([ADR 0085](adr/0085-rule-state-store.md) D5, D15). A call still reads and writes **this
node's copy and never waits**: there is no round trip on the publish path. What it wrote
is sent to the other nodes in the background.

- **What is sent.** Each changed key, whole, to every other node; a key written a
  thousand times while a link is slow is sent once. A write that leaves the key as it
  was (a `kv_max` that is not the largest, an element the set already holds, a value the
  sketch has seen) sends nothing. An idle link sends within 5 ms of the write; a
  congested one waits, and drops nothing.
- **The lag.** A read on another node is normally a few milliseconds behind (measured
  on one machine over loopback: 0.4 to 0.8 ms on an idle link). During a partition both
  sides go on working on their own copies, and when the link is back the copies are
  compared and merged, each key by its type (the table above). Copies are also compared
  every 30 seconds, which repairs anything a link lost.
- **What two nodes can disagree about, and for how long.** Inside the lag: the value of
  a key (a `kv_get` on node B does not see node A's `kv_set` yet), the count of a
  counter (each node sees its own increments at once and the others' a little later, so
  a threshold can be crossed late, or seen crossed by two nodes), and whether a
  `kv_changed` value is new (two nodes that each see the same new value both answer
  `true`). After the lag, nothing, with one exception: a namespace run **at its bounds**
  (next point).
- **A merge is refused at the bounds.** A node takes a key that is new to it, or one
  that would grow, only while its own copy has room under `max_keys`, `max_bytes` and
  `rules.state_max_bytes`, and not in a memory brownout. What it refuses is counted
  (`mqttd_rule_state_replication_refused_total`), what it held is kept as it was, and
  the others offer the key again at every comparison. A namespace run at its bound
  therefore does not hold the same keys on every node. Size it so that it is not.
- **A delete** (`kv_del`, `kv_held` on a false condition, an operator's `state-del`)
  reaches every node, and is remembered for the namespace's `tombstone_window` so that a
  node that was cut off cannot bring the key back; until then the deleted key still
  counts toward `max_keys`. Two things follow from how a delete has to merge:
  - **It deletes what this node holds.** On a key this node holds nothing of, `kv_del`
    answers `false` and does nothing, so a write of that key made on another node and
    not yet arrived survives it.
  - **For every type but `lww`, a delete also covers writes of nodes that had not heard
    of it.** A counter, set, sketch, maximum, minimum or first value deleted on one node
    while another node, not having heard, was still adding to it is deleted *with* what
    was added there: those increments are lost. A write made after the node has heard of
    the delete starts the key afresh and is never covered. An `lww` value is one stamped
    write and is exact: a `kv_set` stamped after the delete survives it, whoever had
    heard what. So do not delete a busy replicated counter to "reset" it; put the window
    in its key (`'n:' + str(timestamp div 3600000)`) and let the old key expire.
- **A counter keeps a row for each run of each node** that has incremented it, so that a
  node that restarts loses no counts (it comes back empty, and would otherwise count
  again from zero under a number the others already hold for it). A counter has at most
  **256 rows**. One with a TTL goes with its key long before that. One that is
  refreshed for ever and outlives that many node restarts refuses the next new run's
  increment (`refused: the counter holds counts of as many nodes as it may`) until it
  is deleted.
- **Expiry and TTLs.** A key expires at the same moment on every node. Between nodes
  the *later* of two expiries wins for every type but `lww`, whose expiry travels with
  its write. Refreshing a key, which is what windows and `kv_held` do, only ever moves
  the expiry later, so this is invisible; a rule that shortens a TTL on one node sees
  another node's later expiry win.
- **Time.** Expiries, `kv_held` and the order of `lww` writes go by the nodes' clocks,
  so **keep them synchronised** (NTP or better). A value stamped more than 60 seconds
  ahead of the receiving node's clock is refused there (`reason="clock_skew"`) until
  that node's clock catches up, so one node with a wrong clock cannot drag the others
  ahead; its writes are simply not seen elsewhere until its clock is fixed.
- **A restart.** A node comes back empty and is filled by the others when its links
  come up (measured: 100,000 small keys in 0.14 s, two nodes in one process over
  loopback; not measured across machines). Until then its rules read nothing.
- **Values are held as they read back from the replicated form**, which has no `-0.0`
  (kept as `0.0`) and no bytes that are not UTF-8 inside an array or a map (a binary on
  its own keeps its bytes).
- `eviction = "lru"` cannot be combined with it, and EMQX's `kv_store` table is always
  `local`.

**Rules files are per node, and so is a declaration.** Two nodes share a namespace when
both declare it `eventual` with the same `tombstone_window`: those two settings are the
declaration's fingerprint, sent with every frame. A node that declares the namespace
otherwise, or not at all, takes nothing of it from the others and counts what it was
sent (`reason="declaration"`, or `undeclared` under the namespace `(undeclared)`). The
bounds, the TTLs and `dedupe_window` are not in the fingerprint and may differ, with
the consequence above for a node with smaller bounds. Ship the same rules file to every
node and compare `summary.same_rules` of `mqttd --admin cluster --json`.

**Upgrading.** `eventual` state travels on the peer links at **peer protocol 14**, which
`v1.2.0` introduces. A node on `v1.1.0` or earlier has no rule engine and
speaks 12 or below: it runs no rules, holds no state and is sent none. The members that speak 14 replicate among
themselves. **Upgrade every node first, then deploy the rules that use state.** A
cluster without an `eventual` namespace puts nothing new on the wire.

**What to watch**: [Watching and managing state](#watching-and-managing-state).

#### When a state call runs

**A state call takes effect when evaluation reaches it, and nothing undoes it.** That is
EMQX's behaviour for its own `kv_store_put`, and evaluation order is EMQX's: every
`SELECT` field, left to right, then the `WHERE`.

- A call in a `SELECT` field runs for **every message the `FROM` selects**, whether or not
  the `WHERE` then passes. `SELECT kv_incr('n') AS n … WHERE payload.ok = true` counts every
  message, not the ones that pass.
- **To write only for messages that match, put the condition first.** `AND` and `OR`
  stop at the operand that decides, and a `CASE` evaluates only the branch it takes:
  `WHERE payload.temp > 30 AND kv_incr('hot') > 5`, or
  `CASE WHEN payload.temp > 30 THEN kv_incr('hot') END AS hot`. An `IN` list is evaluated
  whole, as in EMQX.
- A `CASE x WHEN v THEN …` evaluates `v` and then `x`, again for each `WHEN` it comes to,
  as EMQX does: a call in `x` runs once per `WHEN` tried, so
  `CASE kv_incr('n') WHEN 5 THEN … WHEN 10 THEN …` counts twice on a message that matches
  neither. Count in a field of its own and compare the field:
  `SELECT kv_incr('n') AS n, CASE n WHEN 5 THEN … END AS step`.
- In a `FOREACH`, a call in the collection expression runs once per message, before the
  `WHERE`; one in the `INCASE` once per element; one in the `DO` once per element that
  passed.
- **Nothing is rolled back.** A write stays when a later field fails the rule, when the
  `WHERE` is false, when an action fails, and when the broker then refuses the publish.
- A later call sees an earlier one: in the same statement, in the next rule the message
  matches (rules run in id order), and in the rules a republished message re-enters.

One statement shows all three places a call can stand. `all` counts every reading,
`hot` only the hot ones (the `CASE`), `passed` only those the `WHERE` reached it for:

```sh
cat > readings.jsonl <<'EOF'
{"topic": "t/1", "payload": {"temp": 20}}
{"topic": "t/1", "payload": {"temp": 35}}
{"topic": "t/1", "payload": {"temp": 36}}
EOF
```

```console
$ mqttd --rule-test --sql 'SELECT kv_incr('"'"'all'"'"') AS seen, CASE WHEN payload.temp > 30 THEN kv_incr('"'"'hot'"'"') END AS hot FROM "t/#" WHERE payload.temp > 30 AND kv_incr('"'"'passed'"'"') > 0' --sequence readings.jsonl
#1 +0s t/1 {"temp": 20}
  (no output)
  state rule:test: + "all" = 1 (sum, expires +86400s)
#2 +0s t/1 {"temp": 35}
  {"seen":2,"hot":1}
  state rule:test: ~ "all" = 2 (sum, expires +86400s)
  state rule:test: + "hot" = 1 (sum, expires +86400s)
  state rule:test: + "passed" = 1 (sum, expires +86400s)
#3 +0s t/1 {"temp": 36}
  {"seen":3,"hot":2}
  state rule:test: ~ "all" = 3 (sum, expires +86400s)
  state rule:test: ~ "hot" = 2 (sum, expires +86400s)
  state rule:test: ~ "passed" = 2 (sum, expires +86400s)
```

**Three things that surprise.**

- **A QoS 1 publish that is sent again is evaluated again, and writes again.** A
  publisher that did not see its PUBACK repeats the PUBLISH, and the broker cannot tell
  it from a new message (an inbound QoS 2 publish is deduplicated before the rules, and a
  publish the ACL refuses is never evaluated). Counts are therefore **at least once**
  unless `kv_incr` is given an [idempotency key](#counting-a-message-once).
- **A rule runs again on its own republished output**
  ([Republished messages](#republished-messages): the guard stops only its `republish`
  actions, not its SQL). A rule that counts and republishes into its own `FROM` counts
  twice: once, with an idempotency key that the republished message still carries. Give
  the output a topic the rule's `FROM` does not match.
- **`clientid` of a republished message is the id of the rule that republished it**, not
  the device's. A rule that keys its state by `clientid` and runs on another rule's
  output keeps one key for every device (below). Key by something the first rule
  carried over instead: a topic level (`topic(2)`), or a payload field it selected.

```sh
cat > chain.toml <<'EOF'
[rules.a_copy]
sql = 'SELECT clientid, payload FROM "in/#"'
actions = [{ function = "republish", args = { topic = "mid/x", payload = "${payload}" } }]

[rules.b_count]
sql = 'SELECT clientid, kv_incr(clientid) AS n FROM "mid/#"'
actions = [{ function = "console" }]
EOF
cat > chain.jsonl <<'EOF'
{"topic": "in/1", "clientid": "dev-1"}
{"topic": "in/1", "clientid": "dev-2"}
EOF
```

```console
$ MQTTD_RULES_FILE=chain.toml mqttd --rule-test --sequence chain.jsonl
#1 +0s in/1 {}
  a_copy: passed
    republish mid/x qos 0 {}
  > mid/x (republished by a_copy)
    b_count: passed
      console {"clientid":"a_copy","n":1}
  state rule:b_count: + "a_copy" = 1 (sum, expires +86400s)
#2 +0s in/1 {}
  a_copy: passed
    republish mid/x qos 0 {}
  > mid/x (republished by a_copy)
    b_count: passed
      console {"clientid":"a_copy","n":2}
  state rule:b_count: ~ "a_copy" = 2 (sum, expires +86400s)
```

#### Counting a message once

A counter cannot tell a message that is sent again from a new one, and messages are sent
again. A QoS 1 publisher that did not see its PUBACK repeats the PUBLISH, on the same
connection or after a reconnect, and the broker routes and evaluates it again (only QoS 2
has a window that stops a resend before the rules). A rule that republishes into its own
`FROM` evaluates its own output. For this `kv_incr` takes a fourth argument, an
**idempotency key**: the count goes up only if the rule's namespace has not seen that key.

```sh
cat > orders.jsonl <<'EOF'
{"at": 0,    "topic": "orders/new", "clientid": "c1", "qos": 1, "payload": {"msg": "a1"}}
# the PUBACK was lost: the client sends it again
{"at": 2,    "topic": "orders/new", "clientid": "c1", "qos": 1, "payload": {"msg": "a1"}}
{"at": 10,   "topic": "orders/new", "clientid": "c1", "qos": 1, "payload": {"msg": "a2"}}
{"at": "5m", "topic": "orders/new", "clientid": "c1", "qos": 1, "payload": {"msg": "a1"}}
EOF
```

```console
$ mqttd --rule-test --sql 'SELECT kv_incr(clientid, 1, 3600, payload.msg) AS orders FROM "orders/#"' --sequence orders.jsonl
#1 +0s orders/new {"msg": "a1"}
  {"orders":1}
  state rule:test: + idempotency key "a1" = 1735689600000 (first, expires +300s)
  state rule:test: + "c1" = 1 (sum, expires +3600s)
#2 +2s orders/new {"msg": "a1"}
  {"orders":1}
#3 +10s orders/new {"msg": "a2"}
  {"orders":2}
  state rule:test: + idempotency key "a2" = 1735689610000 (first, expires +310s)
  state rule:test: ~ "c1" = 2 (sum, expires +3610s)
#4 +300s orders/new {"msg": "a1"}
  {"orders":3}
  state rule:test: - idempotency key "a1" (expired +300s)
  state rule:test: + idempotency key "a1" = 1735689900000 (first, expires +600s)
  state rule:test: ~ "c1" = 3 (sum, expires +3900s)
```

- **What a call does.** The first call with a key adds to the counter, and the namespace
  remembers the key for its `dedupe_window`: five minutes unless `[state.<name>]` says
  otherwise, at most one hour and never longer than `max_ttl`, counted from that first
  sight (a resend does not extend it). A later call with a remembered key adds nothing,
  leaves the counter's expiry as it is and returns the count as it is at that moment (`0`
  where the counter has expired meanwhile). After the window the same key is a new
  message, as in step 4. `by` and the TTL have to be written out to reach the fourth
  argument.
- **A key is a string of 1 to 255 bytes.** Anything else fails the rule
  (`bad_idempotency_key`): a message whose id is missing is neither counted twice nor
  left out without a word. A number needs `str(payload.seq)`.
- **The key is new, or not, to the namespace**, whichever counter the call names. One
  message that feeds two counters needs two keys:
  `kv_incr('all', 1, '1h', payload.msg)` followed by
  `kv_incr('mine', 1, '1h', payload.msg)` counts in `all` only. Write
  `'all:' + payload.msg` and `'mine:' + payload.msg`. Rules that name the same declared
  namespace share what it remembers in the same way.

**Which values make a good key.** One that the *publisher* gave the message, so that it
is the same when the message is sent again:

| Value | As an idempotency key |
|---|---|
| A payload field the publisher sets for each message (`payload.msg_id`, `str(payload.seq)`) | Good. Put `clientid` in front (`clientid + ':' + payload.msg_id`) unless the ids are unique across publishers, so that one publisher cannot use up another's ids |
| An MQTT 5 user property or the correlation data (`pub_props.'User-Property'.msg_id`) | Good, in the same way |
| `id` | **No.** mqttd makes it for each PUBLISH it receives, as EMQX does: a resent PUBLISH has a new `id`, and so has a message a rule republished. It is the same only for the rules one received publish matches, so all it stops is two rules of one namespace counting the same publish |
| The MQTT packet identifier | Not readable from a rule, and a client uses it again as soon as it has been acknowledged |
| `timestamp`, `publish_received_at`, `now_timestamp()` | No: the broker's time, new for each PUBLISH received |
| `flags.dup` | No: always `false`, as in EMQX |
| `sha256(payload)` | Only where two different messages never have the same payload |

**What is promised.**

- **On one node, exactly once.** Any number of connections that present one key at the
  same moment make one increment between them. An increment that is refused (no room for
  a new counter, a key of another type) is not remembered: the rule fails, and the
  message counts when it is sent again.
- **Across a cluster, once the remembered key has arrived.** In an `eventual` namespace a
  remembered key is sent to the other nodes like any key, a few milliseconds after it
  was written. A resend that reaches another node after that is not counted. One that
  reaches another node *before* it (a device that reconnects elsewhere and resends at
  once, or the two sides of a partition) is counted there as well: a message is counted
  at most once by each node that sees it, and the nodes' counts add up. Their remembered
  keys then merge into one, and no later sight counts anywhere. A count that is exact
  across nodes needs `consistency = "strong"`, which is a later phase. In a `local`
  namespace every node remembers for itself.
- **Not across a restart**, like all rule state: a node that comes back has forgotten
  what it had seen, until the other nodes of an `eventual` namespace have filled it.

**What it costs in room.** A remembered key is an entry of the namespace like any other:
it counts toward `max_keys` and `max_bytes` (137 bytes and the key's length; 96 more in an
`eventual` namespace) and toward `rules.state_max_bytes` until its window is over. A
namespace that counts 100 messages a second with the default window holds 30,000 of
them: size `max_keys` for the messages of one window, or shorten `dedupe_window`. In a
full namespace the increment is refused (`namespace_full`), never applied without being
remembered. In an `lru` namespace a remembered key is evicted like any key, the least
recently used first, so a full one remembers for less than its window. The call is two
of a message's 1,024 state calls.

**What an operator sees.** [Listings](#watching-and-managing-state) show a remembered
key as a key that starts with a NUL byte (`\u0000`, then the idempotency key), of type
`first`, holding the time it was first seen in milliseconds.
`mqttd --admin state-keys <ns> --prefix AA== --prefix_encoding base64` lists exactly the
remembered keys, and deleting one (`state-del`, with the key in base64) lets its message
count again. No `kv_*` key may start with a NUL byte (`bad_key`), so nothing a publisher
puts in a payload can read, write or pass for one. A remembered key raises no
[`$events/state/expired`](#when-a-key-expires-eventsstateexpired).

#### When a key expires: `$events/state/expired`

A key past its expiry reads as absent from that moment. The broker removes it within
about a second, and a rule can be told: `FROM "$events/state/expired"`. That is how a rule
reacts to something that did **not** happen. "No message from this device for ten
minutes" is a key set again, with a ten-minute expiry, on every message, and a rule on the
key's expiry:

```toml
[state.seen]

[rules.last_seen]
state = "seen"
sql = 'SELECT kv_set(clientid, timestamp, 600) AS at FROM "devices/+/data"'

[rules.silent]
sql = '''SELECT key AS device, value AS last_seen FROM "$events/state/expired" WHERE namespace = 'seen' '''
actions = [{ function = "republish", args = { topic = "alerts/silent/${device}", payload = "${.}" } }]
```

| Field | |
|---|---|
| `event` | `state.expired` |
| `namespace` | the key's namespace: the declared name, or `rule:<id>` for a rule's own. Every rule that selects the event is sent every namespace's expiries, so say which one in the `WHERE` |
| `key` | the key |
| `value` | what `kv_get` read last: the value, a counter's count, a set's elements, a sketch's estimate |
| `type` | the key's type: `lww` (`kv_set`, `kv_changed`), `first` (`kv_set_once`, `kv_held`), `sum` (`kv_incr`), `max`, `min`, `union` (`kv_add`), `hll` |
| `expired_at` | when it expired, in milliseconds |
| `timestamp`, `node` | when the event was raised, and where |

It is about no client: `clientid` and `username` read `undefined`.

- **It is mqttd's own event, and only its exact name selects it.** EMQX has no such event,
  so no wildcard reaches it: `"$events/#"` selects exactly the events it selects in EMQX,
  and a rule ported from there is never sent this one. `"$events/state/#"` is refused at
  load, naming the topic to use. It has no underscore spelling.
- **In a cluster, one member raises it.** A key of a `local` namespace is this node's,
  and so is its event. A key of a namespace declared `consistency = "eventual"` expires
  on every member at the same moment, and **one** of them raises the event: the member
  that a hash of the namespace and the key picks among the members whose rules select
  the event. Each node has its own rules file, so a member with no rule on the event is
  never picked, and if no member has one nothing is raised. The members not picked keep
  the key, read as absent and still counted, until the picked member has said it is past
  it, and then forget it without an event. `expiry_members` in a namespace's
  [replication](#watching-and-managing-state) is how many members a node picks among.
  - **"Silent for X" is silent as the picked member sees it.** The event is raised when
    the key's expiry passes on the picked member, for what that member's copy holds. A
    refresh (or a delete) made on another node that reached it before then stops the
    event. One that has **not arrived yet** does not: the event is raised with the value
    the key held, and the key lives on from the refresh. Replication is normally a few
    milliseconds behind, and an expiry is a time on each node's own clock, so this is
    seen for a device that speaks within that margin of its deadline, and for a TTL
    shorter than the nodes' clocks disagree by.
  - **Exactly one in a stable cluster, at least once around a change of members.** A
    member is there, to another, while their peer link is up. When the picked member's
    link goes before it has said it raised a key's event, the members that are left pick
    among themselves, and one raises it from its own copy: an event the member had not
    yet raised is not lost. What it had raised and not yet said is raised a second time:
    it says how far it has got by whole seconds of expiry, so that is every key it was
    to raise that expired within a second it had not finished (in a mass expiry, its
    share of that second). Two sides of a partition each raise an event for a key. A
    member that has just started is picked only once its copy has been compared with
    the others' (at most a minute); a key that expires meanwhile can be raised by two.
  - **What is not raised.** An event for a key that never reached the picked member's
    copy (a namespace at its bounds there, a link down for longer than the key lived).
    The events a member had taken over from one that left, if it leaves too before it
    has raised them. And nothing is raised by a member whose rules do not select the
    event, even when it is the only one left.

  So ship the rule on the event to every node, and let whatever consumes the alert
  take the same alert twice: the event is **at least once**.
- **Not for a remembered idempotency key.** The keys `kv_incr` remembers
  ([Counting a message once](#counting-a-message-once)) expire without an event, on every member; behind
  a backlog of events they are removed in their turn, and count as keys until then.
- **Without a rule on it, it costs nothing.** No rule's call does anything for it, and
  the broker's one sweeping task only removes what has expired.
- **Late rather than lost.** At most `rules.state_expiry_per_sec` events are raised a
  second (1,000 by default; `MQTTD_RULES_STATE_EXPIRY_PER_SEC`), a tenth of a second's
  worth at a time, earliest expiry first (to the second: keys that expire within the same
  second come in no promised order). When a whole site falls silent at once its events
  come late, and none is dropped. Until a key's event has been raised the key reads as
  absent **and still counts toward its namespace's `max_keys` and `max_bytes`**: a full
  namespace whose keys have all expired takes no new key (`namespace_full`) until events
  have been raised for some. A key written again after it expired is a new key; the old
  one still raises its event, with the value it held.
- **Not across a restart, a reload that drops the namespace, or an eviction.** State is
  in memory: a broker that stops before it has raised an event never raises it (in an
  `eventual` namespace the other members raise what one stopped member had not; if all
  stop, nothing does), and a device that was already silent when the broker started is
  not noticed until it has spoken once. A namespace a reload drops goes with its keys, silently. A key an `lru`
  namespace evicts before it expired raises nothing; one that had expired is kept for its
  event and another key is evicted. `kv_del` is not an expiry, and EMQX's `kv_store` table
  has none.
- **Its rules run on a task of their own**, not on a connection and not in the broker's
  routing loop, with an empty `proc_dict_*` dictionary. What they republish is routed like
  any event's. They may call the state functions, and may set the key that expired again:
  the shortest TTL is a second, so a rule that does gets one event a second for that key.
- **Try it:** `mqttd --rule-test --event state.expired --topic <key> --payload <value>`
  builds a sample (in a namespace called `sample`), and
  [`--sequence`](#replay-a-sequence-mqttd---rule-test---sequence) raises the real one when
  its clock passes a key's expiry.

#### EMQX's own: `kv_store_*` and `proc_dict_*`

EMQX's rule engine has two kinds of memory of its own. Both are provided under EMQX's
names with EMQX's results (probed on EMQX 6.3.1), so a rule that uses them moves over
unchanged. For a rule you write for mqttd, prefer `kv_*`: it expires, it has types, and
it can be replicated.

**EMQX's table: `kv_store_*`.**

| Function | Returns |
|---|---|
| `kv_store_put(key, value)` | `true` |
| `kv_store_get(key)`, `kv_store_get(key, default)` | the value; `undefined`, or `default`, when there is no such key |
| `kv_store_del(key)` | `true`, whether or not the key was there |

- **Scope: one table per node, shared by every rule on it**, whatever a rule's `state`
  key says. It is the reserved namespace `kv_store`: always `local`, never replicated,
  and **its keys never expire** and raise no expiry event. A key is there until a rule or
  an operator deletes it, or the node restarts.
- A key and a value may be of any type, and a key is matched exactly: `1`, `1.0` and
  `'1'` are three keys, `0.0` and `-0.0` two, a map is the same key whatever order it was
  written in. `undefined` is a value like any other: `kv_store_get(key, default)` returns
  it, not the default. The default is evaluated whether or not it is used.
- They take effect when evaluation reaches them, a `SELECT` field before the `WHERE`,
  exactly as `kv_*` ([When a state call runs](#when-a-state-call-runs)).

**EMQX's process dictionary: `proc_dict_*`.**

| Function | Returns |
|---|---|
| `proc_dict_put(key, value)` | the value held before, or `undefined` |
| `proc_dict_get(key)` | the value, or `undefined` |
| `proc_dict_del(key)` | the value held before, or `undefined` |

In EMQX these work on the dictionary of the process that evaluates the rule, and that
process is the client's connection. Here it is **one dictionary per client connection**,
with the same reach:

- It is empty when the client connects and gone when the connection ends. A reconnect, a
  session that is resumed and a connection that takes the client id over all start with an
  empty one, as they do in EMQX.
- Everything that connection evaluates works on it: the client's publishes and the
  messages their rules republish, its `client/…`, `auth/…` and `session/…` events
  (`client/disconnected` still sees it), `message/delivered` and `message/acked` for the
  deliveries to it, and `message/dropped` and `message/delivery_dropped` about its
  publishes and deliveries while it is connected. So a rule on `client/connected` can put
  a value that a rule on the client's publishes reads.
- No other client's rules see it, and neither does a rule on another node. It is in no
  namespace and is never replicated.

A key and a value may be of any type, and a key is matched exactly, as for `kv_store_*`.
A key that holds `undefined` and a key that is not there answer alike, as in EMQX.

**What differs from EMQX**, all of it also in
[Differences from EMQX](#differences-from-emqx):

- **They are bounded.** EMQX's table and dictionaries grow until the node runs out of
  memory. Here a `kv_store_put` key is at most 256 bytes and a value 4 KiB, each as the
  rule engine writes it, and the table holds 100,000 keys and 64 MiB unless
  `[state.kv_store]` says otherwise. A connection's dictionary holds at most 64 keys,
  and 64 KiB of keys and values together; `proc_dict_del` frees a key. Past a bound the
  call fails the rule, where EMQX would have stored the value. Both count against
  `rules.state_max_bytes`.
- **Three evaluations run where there is no connection**, and work on an empty
  dictionary that is discarded afterwards; in EMQX each still sees the client's:
  - a Will's rules (EMQX evaluates them in the connection's process as it ends);
  - an event about a session that has no connection, such as `message/delivery_dropped`
    for an offline session (EMQX keeps the process, and its dictionary, for as long as
    the session waits to be resumed);
  - `message/dropped` for a message that a rule republished, or for a Will.

  The rules of [`$events/state/expired`](#when-a-key-expires-eventsstateexpired), which
  EMQX does not have, run on an empty dictionary too.
- **A dry run does not touch them.** `--rule-test`, `--check-rules` and the admin API's
  rule test work on an empty table and an empty dictionary of their own. EMQX's SQL test
  writes the node's real table. (For the dictionary EMQX's test over its API is the
  same as here: each request is a process of its own.)
- **A wrong number of arguments** fails the load, as for every function; in EMQX it
  fails the rule on each message.
- **`rules.state_max_bytes = 0` switches them off** with the rest of rule state: a rules
  file that calls them then does not load.

#### Bounds and errors

Keys carry client ids, topic levels and payload fields, so everything a message can make
the broker hold is bounded.

| Bound | Value | Set by |
|---|---|---|
| The whole store, on one node: every namespace and every connection's dictionary | 256 MiB | `rules.state_max_bytes` (`MQTTD_RULES_STATE_MAX_BYTES`) in the broker's configuration, read at startup. A rules file cannot raise it. `0` switches rule state off |
| A namespace | 100,000 keys, 64 MiB | `max_keys` (at most 1,000,000), `max_bytes` (at most the store's ceiling). The namespaces' bounds may add up to more than the ceiling; whichever is reached first refuses |
| Namespaces in a file | 64 declared, and one of its own per rule that uses state without naming one | fixed |
| A key | 256 bytes | fixed |
| A value | 4 KiB as written | fixed |
| A set | 1,024 elements of at most 256 bytes each | fixed |
| A sketch | 12 KiB | fixed |
| A counter | 64 bits a node; 256 rows in an `eventual` namespace | fixed |
| An idempotency key | 255 bytes | fixed |
| A connection's `proc_dict_*` dictionary | 64 keys, and 64 KiB of keys and values | fixed |
| State calls by one message | 1,024, across every rule it matches and every message they republish. A `kv_incr` with an idempotency key is two | fixed |
| What one message reads from state | part of its 1 MiB function budget ([The rules file](#the-rules-file)), so a `FOREACH` cannot multiply a stored value into a large message | fixed |
| Expiry events raised by a node | 1,000 a second | `rules.state_expiry_per_sec` (`MQTTD_RULES_STATE_EXPIRY_PER_SEC`), read at startup |

**What a key is accounted as**, toward `max_bytes` and the ceiling: its own bytes, what
it holds, and 128 bytes for the entry. What it holds is a value's bytes as written; 8
bytes for a counter, a maximum's number as written, or a `kv_held` time; each element of
a set and 32 bytes more; a sketch's registers (four bytes each while few are set, 12 KiB
at the most) and 128 bytes. In an `eventual` namespace a key is 96 bytes more, a deleted
key that is still remembered is a key without a value, and a counter 32 bytes and the
node's name for each row beyond the first. So a counter under a 20-byte key is 156 bytes
`local` and 252 `eventual`, and a namespace of 100,000 of them 15.6 MB or 25.2 MB
([SIZING.md](SIZING.md#rule-state) has the arithmetic for sizing a namespace).

**A refused call fails the rule**, for that message: it is counted
(`mqttd_rule_evaluations_total{result="failed"}`), logged and traced like any SQL error,
and the message itself is still routed. It is never "no result": a `WHERE` does not pass
or fail silently because the store refused. The error starts with the function and a
reason:

```text
kv_incr(): namespace_full: namespace `x` holds 2 keys and 274 bytes (max_keys 2, max_bytes 67108864); a new key does not fit
```

| Reason | What triggers it | What to do |
|---|---|---|
| `bad_key` | A key that is not a string (`a key is a string, got a undefined`: a missing field, or a `"double-quoted"` name), is empty or longer than 256 bytes (`a key is 1 to 256 bytes, got 300`), or starts with a NUL byte. For `kv_store_*`: a key over 256 bytes as written | Guard the field (`is_str(payload.id)`), or shorten the key: `sha256(…)` of a long value is 64 bytes |
| `bad_value` | Storing `undefined` (`a value cannot be undefined (kv_del deletes a key)`); a `by` of `kv_incr` that is not an integer; a `kv_max`/`kv_min` value that is not a number | Guard the field, or `coalesce` it |
| `value_too_large` | A value over 4 KiB, or a set element over 256 bytes, as written (`a value is 5000 bytes as written; at most 4096`) | Store less: the fields you need, not the payload |
| `bad_ttl` | A TTL that is not a positive whole number of seconds or a duration such as `'10m'`, or is longer than the namespace's `max_ttl` (`a TTL is at most the namespace's max_ttl, 2592000 seconds`) | Raise `max_ttl`, or name a shorter TTL |
| `bad_idempotency_key` | `kv_incr`'s fourth argument is not a string of 1 to 255 bytes: usually a message without the id field | Intended: such a message is neither counted twice nor dropped silently. Guard it in the `WHERE` if it should be skipped instead |
| `wrong_type` | A function of one type on a key another type's function created (``the key holds a value of type `lww`, and this is an operation on type `sum` ``) | Two rules, or two functions, are using one key: give them different prefixes |
| `namespace_full` | A call that would create a key, in a namespace at its `max_keys` or `max_bytes`. With `eviction = "lru"` the least recently used key goes instead. Existing keys still update | Raise the bound, shorten TTLs, or see what fills it: `mqttd --admin state-keys <ns>` |
| `store_full` | The same, when all namespaces and dictionaries together hold `rules.state_max_bytes` | Raise the ceiling (a restart), or lower the namespaces' own bounds so that one cannot starve the others |
| `brownout` | A call that would create a key while the broker is over its **memory** watermark. Existing keys still update, expire and delete; nothing is evicted | The broker is short of memory: [OPERATIONS.md](OPERATIONS.md#rule-state) |
| `refused` | A counter that would pass 64 bits; a set that holds 1,024 elements; in an `eventual` namespace, a counter that has 256 rows | Delete the key, or key it by a window so that it expires |
| `dictionary_full` | A `proc_dict_put` past 64 keys or 64 KiB on this connection. What was held is kept | `proc_dict_del` what is no longer needed |
| (no reason word) `this message already made 1024 state calls …; the rest fail` | The message's 1,025th state call, counting the rules its republished messages run | Fewer calls per element of a `FOREACH`, or fewer rules on the topic |
| (no reason word) `the values this message's rules read from state would pass 1048576 bytes …` | Reads that add up to more than the message's 1 MiB function budget | Read less per message |

`namespace_full`, `store_full`, `brownout`, `wrong_type` and `refused` are refusals by
the store, and are also counted in `mqttd_rule_state_ops_total{result}`. The others are
refused by the rule engine before the store is asked, and are counted only as the
rule's failed evaluation.

**At load**, not per message: a file that uses state where it is switched off
(``rule state is switched off: `rules.state_max_bytes` is 0 (set it above 0 for rules to keep state; see RULES.md)``),
an unknown key in a `[state.<name>]` table, a bound out of its range, a `state` key that
names no declared namespace, and a wrong number of arguments.

#### State is not a system of record

The store makes live decisions. It is not a ledger, and three things say why:

- **It is in memory.** A node that stops loses what only it held; a cluster that stops
  loses everything.
- **`eventual` counters can be read before every node's increments have arrived**, so a
  threshold can fire late, or on two nodes. A node lost before it has sent its last
  increments (normally those of the last few milliseconds) takes them with it.
- **Counts are at least once** without an idempotency key, and with one a message that
  reaches two nodes inside the replication lag is counted by both
  ([Counting a message once](#counting-a-message-once)).

**Billing is the worked example.** Do not bill from a counter. Publish each billable
event as a durable QoS 1 message that the billing system consumes with a persistent
session and deduplicates by the publisher's id, and use the store only to decide what to
do *now* (throttle, alert, cut off):

```toml
[state.quota]
default_ttl = "2h"
dedupe_window = "10m"

# The record. No state: every request goes to the billing system, with its id.
[rules.billing_event]
sql = '''
SELECT topic(2) AS tenant, payload.request_id AS request_id, payload.units AS units, timestamp AS at
FROM "api/+/requests"
WHERE is_str(payload.request_id)
'''
actions = [{ function = "republish", args = { topic = "billing/${tenant}", qos = 1, payload = "${.}" } }]

# The decision. A count per tenant and hour, each request counted once.
[rules.quota]
state = "quota"
sql = '''
SELECT topic(2) AS tenant,
       kv_incr(topic(2) + ':' + str(timestamp div 3600000), 1, '2h',
               topic(2) + ':' + payload.request_id) AS used
FROM "api/+/requests"
WHERE used > 3
'''
actions = [{ function = "republish", args = { topic = "quota/exceeded/${tenant}", qos = 1, payload = "${.}" } }]
```

If the quota over-admits a few requests during a partition, or forgets its count at a
restart, the bill is still right, because the bill never read the counter. The cookbook
runs this pair on a sequence with a request that is sent twice
([recipe 20](RULES-COOKBOOK.md#20-a-quota-and-the-billing-record-beside-it)). A count
that is exact across a cluster needs `consistency = "strong"`, which is a later phase
and is refused at load today.

#### Testing a rule that keeps state

`mqttd --rule-test`, `mqttd --check-rules` and the admin API's rule test work on an empty
store of their own that is dropped afterwards: **they never read or write the state the
running rules keep** (EMQX's SQL test writes the node's real table). `proc_dict_*` work
on an empty dictionary of the test's own, never a connection's. Within one test a later
call sees an earlier one:

```console
$ mqttd --rule-test --sql 'SELECT kv_incr(clientid) AS first, kv_incr(clientid) AS second, kv_changed(topic, qos) AS changed FROM "t/#"'
{"first":1,"second":2,"changed":true}
```

One message does not show what a rule does with what it remembers.
[`mqttd --rule-test --sequence`](#replay-a-sequence-mqttd---rule-test---sequence) replays
a list of messages, each at a time of its own, on one such store and on a clock the
sequence drives, and prints what every step changed in the store: `+` a new key, `~` a
changed value or expiry, `-` a key that is gone. Expiry events fire when the sequence's
clock passes a key's expiry. Write the sequence first, with the output you expect, as
you would write a test: every transcript in this section and every stateful recipe of
the [cookbook](RULES-COOKBOOK.md#rules-that-remember) is one, and CI runs them. A replay
is one node: it shows what an `eventual` namespace does on one member, not the lag
between two.

#### What state costs

A state call is one operation on an in-memory map under a lock held for that operation
only. It never waits, in a `local` namespace or an `eventual` one, and a rules file that
calls none pays nothing. A `proc_dict_*` call takes no lock at all: the dictionary
belongs to the connection that is evaluating.

All figures below are from `cargo bench -p mqttd --bench rule_state` on one Apple M1 Pro
(eight cores), 2026-10, taken while the features were built. **The machine was shared
with other work for most of them**, and rounds of one binary differed by tens of percent
(up to a factor of five for the idempotency figures), so read them as the order of
magnitude and the ratios, not as a guarantee. They are microbenchmarks of the store and
of one rule's evaluation, not a cluster benchmark, and nothing here was measured across
machines.

The first, second and fifth rows, and the `eventual` figure under the table, were
measured again for `v1.2.0` on 2026-10-12: the same machine, still not idle (load
average 9 to 21), the fastest of three rounds.

| | Time |
|---|---|
| A publish evaluated against one rule, no state call | 1.40 µs |
| The same with one `kv_incr` | 1.76 µs |
| with one `kv_held` | 1.9 µs |
| with one `kv_hll_add` | 2.1 µs |
| with one `kv_incr` and an idempotency key (a message already seen) | 2.23 µs |
| The store's part of a call, one thread | 0.11 to 0.15 µs |
| Every worker calling at once, each on keys of its own: 2, 4, 8 threads | 0.14, 0.20, 0.33 µs a call |
| Every worker incrementing **one** key: 2, 4, 8 threads | 0.19, 0.63, 1.9 µs a call |
| A new key in a full `lru` namespace (an eviction) | 0.9 µs alone; about 10 µs when eight threads do nothing else |
| `kv_incr` with an idempotency key, in the store: seen before, new | 0.22 µs, 0.45 µs |

- **One call adds about 0.4 to 0.5 µs to a publish**, of which the store is a third; the
  rest is evaluating the call's arguments. A key per device spreads over the store's 64
  shards a namespace; one key that every connection increments is the contended case.
- **On Linux** (the same benchmark in an arm64 container, eight cores): a call is
  0.19 µs alone; on keys of their own 0.23, 0.32 and 0.49 µs with two, four and eight
  threads; all on one key 0.3 to 0.4, 0.95 and 3.0 µs.
- **An `eventual` namespace costs the same on the publish path**: a publish with a
  `kv_incr` 1.84 µs beside 1.76 µs `local`. Between two nodes on one machine's loopback
  (the same day and conditions), a write on one was readable on the other 1.3 ms later,
  and a peer caught up on 100,000 keys in 89 ms. In the store a write is 0.16 µs, and 0.27 to
  0.30 µs while a peer link keeps up (the key is put back in the order the links read).
  With eight threads writing keys of their own, 0.9 µs a call beside 0.34 µs `local`,
  and 1.65 µs when every write is a `kv_set`, each of which takes a stamp of the node's
  one clock. Not compared against the previous build run in turn.
- **On the wire**, per key and per peer, for whatever changed in the 5 ms before: a
  counter about 65 bytes, a 44-byte value about 105, a `kv_held` time 74, a deleted key
  38, a set of ten client ids 175, a sketch of 1,000 values about 3 KiB. Every node
  holds the whole namespace, and a changed key is sent to every other node.
- **Expiry is not on a call's path.** One task looks through the namespaces about once a
  second (0.5 µs for a `local` namespace of 100,000 keys with nothing due) and removes
  an expired key in about 0.14 µs, with or without a rule on its event. The rules of the
  event are evaluated on that task, at no more than `rules.state_expiry_per_sec`.
  **The sweep over an `eventual` namespace and the hand-over of events between members
  have not been measured**: the machine was too busy for the numbers to be trusted. From
  the code, a write to an `eventual` namespace gained one comparison and an entry 16
  bytes.
- `kv_hll_add` is the dearest call, about twice a `kv_incr` in the store: it works out
  its estimate each time.

### Watching and managing state

How full each namespace is, why a call was refused, how replication stands and what a
key holds ([ADR 0085](adr/0085-rule-state-store.md) D10).

**Metrics**, on `GET /metrics`, by namespace. `namespace` is a name the rules file
declares, `kv_store`, or `rule:<id>`; no label is ever a key. A scrape reads the store
as it is at that moment.

| Series | What it tells you |
|---|---|
| `mqttd_rule_state_keys{namespace}`, `mqttd_rule_state_bytes{namespace}` | What the namespace holds against its `max_keys` and `max_bytes`. Alert before it is full: a full namespace fails the rules that would create a key |
| `mqttd_rule_state_ops_total{namespace,op,result}` | State calls that reached the store, by operation and result: `ok`, or the refusal (`namespace_full`, `store_full`, `brownout`, `wrong_type`, `refused`; [Bounds and errors](#bounds-and-errors)). Anything but `ok` is a rule failing |
| `mqttd_rule_state_expired_total{namespace}` | Keys whose expiry this node is done with |
| `mqttd_rule_state_expiry_backlog{namespace}` | Keys past their expiry that are still held: waiting for their event at this node's pace, or, in an `eventual` namespace, for the member that raises it. They read as absent and count toward the bounds. It should return to zero; one that grows means events arrive faster than `rules.state_expiry_per_sec` |
| `mqttd_rule_state_replication_pending{namespace}` | `eventual`: the changed keys the peer link furthest behind has yet to send. At most the keys there are |
| `mqttd_rule_state_replication_lag_seconds{namespace}` | `eventual`: how long that link has had something to send. Near zero normally; it grows while a peer is slow or away |
| `mqttd_rule_state_replication_refused_total{namespace,reason}` | `eventual`: what peers sent that this node did not take. `namespace_full`, `store_full`, `brownout`: this node's copy has no room, and holds fewer keys than the others. `declaration`: the peer declares the namespace with another mode or `tombstone_window`. `undeclared` (under the namespace `(undeclared)`): this node's rules file does not declare it `eventual` at all. `clock_skew`: the sender's clock is more than 60 seconds ahead. `malformed`: a frame or a state this node cannot read. Any of them rising means the nodes' copies differ |
| `mqttd_rule_state_dictionary_bytes`, `mqttd_rule_state_dictionary_refused_total` | What the connections' `proc_dict_*` dictionaries hold together, and puts refused room |

```promql
# A namespace above 80% of its keys (max_keys is in `mqttd --admin state` and on $SYS).
mqttd_rule_state_keys{namespace="fleet"} > 0.8 * 50000
# Rules failing because the store refused.
sum by (namespace, result) (rate(mqttd_rule_state_ops_total{result!="ok"}[5m])) > 0
# Copies that cannot converge.
sum by (namespace, reason) (rate(mqttd_rule_state_replication_refused_total[5m])) > 0
```

- **`$SYS`**: with `[rules] sys_interval_secs`, one message per namespace on
  `$SYS/brokers/<node>/rule_state/<namespace>` each interval: its mode, bounds, keys,
  bytes, counts, rates and, for an `eventual` namespace, how its replication stands. It
  is a subtree of its own: a grant on `$SYS/brokers/+/rules/#` does not cover it.
- **The trace** shows a refused call as its rule's error, with the reason first:
  ``kv_set(): namespace_full: namespace `alerts` holds 100000 keys …``.
- **The admin API and CLI**: `mqttd --admin state` (the namespaces and their counts, a
  viewer's), `state-keys <ns>` (each key with its type, size and expiry; `--prefix`,
  `--expires-within`, `--no-expiry` select, `--values` adds the values) and
  `state-get <ns> <key>` (an operator's), and `state-del <ns> <key>` (an operator who is
  a listed rules writer; audited; in an `eventual` namespace the delete reaches every
  node, as a rule's `kv_del` does):
  [ADMIN-CLI.md](ADMIN-CLI.md#state-state-keys-state-get-state-del),
  [ADMIN-API.md](ADMIN-API.md#rule-state). Each node answers for its own copy.
- **Not built yet:** removing many keys at once and changing the expiry of stored keys
  are planned for a later release ([ADR 0085](adr/0085-rule-state-store.md), T13 to
  T15). Today an operator deletes keys one at a time, and a rule's TTL decides when a
  key goes.

**Keys and values are payload data.** A key is built from client ids, topic levels and
payload fields. Metrics and `$SYS` therefore carry counts and never a key or a value, a
viewer of the admin API sees counts only, and the audit log names a key by its SHA-256.
Only an operator lists keys and reads a value.

**What looking costs.** None of it is on the publish path, and a listing takes a shard's
lock for 64 keys at a time. Measured beside publishes (the same benchmark, `-- inspect`,
one run on the same shared machine): in a namespace of 100,000 keys a state call takes
0.14 µs alone and 0.30 µs while another thread lists every key without pause (0.35 and
0.49 µs with four threads calling, 0.63 and 0.98 µs with eight); at 1,000,000 keys, the
most a namespace may hold, 0.26 and 2.6 µs (1.14 and 3.1 µs with eight). Reading the
counts, as a scrape and a `$SYS` tick do, takes under 1 µs.

## Actions

### `republish`

```toml
{ function = "republish", args = { topic = "alerts/${clientid}", qos = 1, payload = "${.}" } }
```

| Arg | Default (EMQX's) | |
|---|---|---|
| `topic` | — (required) | A template. A rendered topic that is empty, has a wildcard, NUL or `$share/`, is in `$SYS` (reserved for the broker; a Mosquitto bridge's `$SYS/broker/connection/<id>/state` is not), or is over 65,535 bytes fails the action, not the rule; the loader warns when the template's fixed start (or the whole topic, for one without placeholders) is already reserved, such as `$SYS/brokers/${x}`; one whose placeholder decides, such as `$SYS/${x}/y`, is not warned about. A topic built from the publisher's values needs a [guard](#security-values-the-publisher-chooses). |
| `qos` | `"${qos}"` | 0, 1, 2 or one placeholder. **The placeholder reads the rule's output, not the input message**, as in EMQX: a rule that does not select `qos` (or `*`) republishes at **QoS 0**. A literal outside 0 to 2 fails the load; a placeholder that renders one fails the action. |
| `retain` | `"${retain}"` | A boolean or one placeholder. A publish has no `retain` field (it is `flags.retain`), so this defaults to false unless the SQL selects `flags.retain AS retain`. |
| `payload` | `"${payload}"` | A template. An empty string is the whole output as JSON (`${.}`). `${payload}` keeps a binary payload's exact bytes. An event has no payload: give an event rule's republish one. |
| `user_properties` | `"${user_properties}"` | One placeholder naming a map (or EMQX's `[{key, value}]` list) in the output. `"${pub_props.'User-Property'}"` carries the publisher's properties in wire order, duplicates included. If absent, none are sent. |
| `mqtt_properties` | none | `Payload-Format-Indicator`, `Message-Expiry-Interval`, `Content-Type`, `Response-Topic`, `Correlation-Data`; each value is a template. A `Payload-Format-Indicator` or `Message-Expiry-Interval` that does not render as a valid number, or a `Response-Topic` that is not a valid topic name, is dropped, as in EMQX, and the message still goes out. A placeholder for a value the publisher did not send renders as `undefined` like any other, so `"Content-Type" = "${pub_props.'Content-Type'}"` sends `Content-Type: undefined` for a publish without one: give it a default with `coalesce()` ([recipe 16](RULES-COOKBOOK.md#16-mqtt-5-user-properties-in-and-out)). |
| `direct_dispatch` | `false` | A boolean or one placeholder, rendered per message. `false`: the message re-enters the rule engine ([Republished messages](#republished-messages)). `true`: it goes straight to subscribers, as in EMQX: no rule runs on it and it is **not retained**, whatever `retain` says (it is delivered live, with the retain flag clear). Only a boolean `true` is true: a placeholder that renders anything else, or nothing, is `false`, as in EMQX (which logs `bad_direct_dispatch_resolved_value`). A literal string other than `"true"`, `"false"` or `""` is `false` on every message, with a load warning. |

**Templates.** `${path}` reads the rule's **output** (what `SELECT` produced), with the
path syntax of the SQL: `${payload.a.b}`, `${pub_props.'User-Property'.k}`,
`${list[1]}`. `${.}` is the whole output as JSON. A missing value renders as
`undefined`, as in EMQX, so a mistake shows up in the message instead of silently
disappearing. A string or binary placeholder renders its own bytes, whatever they are.
JSON holds text, so where a value is JSON-encoded (`${.}`, a map or an array in a
placeholder, the `console` line, `json_encode`) each byte sequence that is not UTF-8
becomes U+FFFD, as in EMQX: select `base64_encode(payload)` or `bin2hexstr(payload)` to
keep the bytes.

**Size.** A derived message is not bounded by `limits.max_packet_size`, which limits what
clients send. A subscriber whose MQTT 5 Maximum Packet Size it exceeds does not get its
copy (`mqttd_publish_dropped_total{reason="too-large"}`), as for any message.

### Republished messages

A republished message is a new message, and the rules see it as they see any other:
every rule whose `FROM` matches its topic runs on it, so one rule's output can be
another's input. This is EMQX's behaviour with `direct_dispatch = false`, its default.
The rules see it as EMQX shows it (`emqx_rule_actions:republish_clientinfo/1`):

| Field | Value |
|---|---|
| `clientid` | The id of the rule that republished it |
| `username`, `peerhost`, `peername` | `undefined` (`SELECT *` shows `"undefined"`) |
| `topic`, `qos`, `payload`, `pub_props` | What the action set; `pub_props` has `User-Property` (and `User-Property-Pairs` when it has any) and the `mqtt_properties` it set |
| `flags` | The trigger's, with the action's `retain`: `{"dup": false, "retain": …}`, or `{"retain": …}` alone in a chain an event started, since an event has no `flags` |
| `publish_received_at`, `timestamp`, `id` | When it was republished, and a new id |

**Loops.** As in EMQX, a rule does not republish a message it republished itself: it
still runs on it — its `WHERE`, its other actions — but its `republish` actions are
skipped (EMQX logs this as `recursive_republish_detected`). EMQX counts the skipped
action as a success, and so does mqttd; it is also counted in
`mqttd_rule_recursive_republish_total{rule,guard="same_rule"}` and logged at DEBUG.
A rule republishing into its own `FROM` therefore publishes once, not forever.

Two rules republishing into each other's `FROM` are not caught by that guard. EMQX
recurses until the publisher's connection process reaches its heap limit and is killed
(EMQX 6.3.1 ran about 1,500 rounds, then dropped the connection and delivered nothing).
mqttd stops the chain **32 republishes** from the message that started it: the message
32 deep is still evaluated, but its rules' `republish` actions fail, counted as failed
actions and in `mqttd_rule_recursive_republish_total{rule,guard="depth"}`, with the
rule's WARN and last error. No working EMQX configuration chains that deep; real
pipelines are a few rules long. The whole chain shares the original message's
[limits](#the-rules-file) — 1,024 effects and 4 MiB plus four times its payload — so a
chain or a loop multiplies a publish no more than one rule can.

**Order.** EMQX publishes a republished message from inside the hook that evaluates the
message it came from, so a subscriber to everything sees the deepest message first: for
`t/a` → rule A → `t/b` → rule B → `out/b`, EMQX delivers `out/b`, `t/b`, `t/a`. mqttd
routes the original first — the hub routes derived messages only once it has accepted
the original, so a refused publish leaves nothing behind — then the derived messages in
EMQX's order: `t/a`, `out/b`, `t/b`.

**Acknowledgement.** Everything a publish leads to, through any number of rules, is
part of its batch: charged to its ingress credit, and at QoS ≥ 1 behind a QoS ≥ 1
publish, gated, so the PUBACK or PUBREC waits for all of it
([Delivery guarantees](#delivery-guarantees-qos-0-1-and-2)).

`direct_dispatch = true` opts a message out: no rule runs on it and it is not retained.

**Upgrading from a build of `main` older than `v1.2.0`.** No release did this: until
2026-10-10 a republished message never re-entered the rules in a build of `main`. A rules file written for such a build starts chaining on a later one: a rule
whose output topic another rule's `FROM` matches now triggers that rule too. Check
each `republish` topic against every `FROM` (`mqttd --check-rules` lists them), and set
`direct_dispatch = true` on the actions that must not trigger anything.

### `console`

```toml
{ function = "console" }
```

Logs the output at INFO as `rule console action rule=<id> output=<json>`. Use it for
debugging, not as a data path.

### No sinks

There are no Kafka, HTTP, database or other data-integration actions (ADR 0083 §4). An
action that names one, an EMQX bridge id like `"kafka:my_sink"`, is refused at load.
Republish to a topic and consume it with a `$share` group
([INTEGRATION.md](INTEGRATION.md)). For an MQTT sink, use
[mqtt-bridge](BRIDGE.md). What else rules cannot do, and what to use instead, is in the
cookbook's [What rules cannot do](RULES-COOKBOOK.md#what-rules-cannot-do).

## Operating rules

| Task | How |
|---|---|
| Validate a rules file | `mqttd --check-rules <file>` (exit 0 OK, 1 invalid, 2 usage) lists every rule it loaded. With no file it loads the effective configuration and checks its `rules.file`. `mqttd --check-config --preflight` loads it too. See [Check a file](#check-a-file-mqttd---check-rules). |
| Try a statement | `mqttd --rule-test --sql '<statement>' [--topic t] [--payload p] [--clientid c] [--username u] [--qos n] [--event e]` prints each output as JSON. This is EMQX's "SQL test", offline; a `$events` statement runs against a sample event. See [Try a statement](#try-a-statement-mqttd---rule-test). |
| Try a rule that keeps state | `mqttd --rule-test [--sql '<statement>'] --sequence <file> [--show-state]` replays a file of messages (one JSON object per line, each with its time) on a store of its own and a clock the sequence drives, and prints each step's outputs and what it changed in the store; without `--sql`, through every rule of the configured rules file, actions included. See [Replay a sequence](#replay-a-sequence-mqttd---rule-test---sequence). |
| Change rules | Edit the file, then `SIGHUP` (`kill -HUP <pid>`; under the shipped systemd unit, `systemctl reload mqttd`; in a container, `docker kill --signal=HUP <container>`). With `MQTTD_CONFIG_WATCH` set, the file watcher picks the edit up on its own; the image has no shell to send a signal from, so the Helm chart turns the watcher on. With the admin API (`admin.bind` and its mTLS certificates), `mqttd --admin reload` or `POST /admin/v1/reload` does the same ([ADMIN-CLI.md](ADMIN-CLI.md#config-reload)). For a subject in `[rules] admin_writers`, `mqttd --admin rules-apply` and `PUT`/`DELETE /admin/v1/rule` write the file and reload it in one step ([Through the admin API](#through-the-admin-api)). The next publish runs the new rules. A file that does not load is rejected with the reload, keeping the running rules: the **whole** reload, so a broken rules file also holds back an ACL or credential change made at the same time. |
| Confirm every node runs the same rules | `mqttd_rules_info{checksum}`: the file's SHA-256, one series at 1 per node (a checksum replaced by a reload stays exported at 0). The same digest is in `/statusz` (`rules.digest`), in each node's `$SYS/brokers/<node>/rules` summary, and, compared across nodes, in `summary.same_rules` of `mqttd --admin cluster --json`. Rules are per-node configuration like the ACL file, so a node with a different file evaluates its own clients' publishes with different rules. |
| Watch rules work | On `GET /metrics`, served at `MQTTD_HEALTH_BIND` or `MQTTD_METRICS_BIND`: `mqttd_rule_evaluations_total{rule,result}` (`passed`, `no_result`, `failed`) and `mqttd_rule_actions_total{rule,result}` (`ok`, `failed`) are EMQX's per-rule counters. An action is counted once its outcome is known: a republish is `ok` when the broker routed it (accepted it, for a QoS ≥ 1 message behind a QoS ≥ 1 publish and for every message an event or a Will derives; routed it, for anything else) and `failed` when it could not render, when the broker refused it, when the hub refused its original (and so routed none of its derived messages), or when its fate is unknown. `ok` does not follow each copy to its subscribers: a subscriber's own limits can drop one later (a full offline queue), counted in `mqttd_publish_dropped_total` as for any message. `mqttd_rules_loaded` is the number of enabled rules. A rule whose statement or action fails logs one WARN per rule per 10 s with the error; the rest are at DEBUG. The same counts, with rates and the last error, are on `$SYS/brokers/<node>/rules/<id>` with `sys_interval_secs` set, and in `mqttd --admin rules` ([Watch and edit rules live](#watch-and-edit-rules-live)). |

Alert on a failing rule, both its statement and its actions:

```promql
sum by (rule) (rate(mqttd_rule_evaluations_total{result="failed"}[5m])) > 0
sum by (rule) (rate(mqttd_rule_actions_total{result="failed"}[5m])) > 0
```

### Shipping the rules file

None of the shipped packagings sets `MQTTD_RULES_FILE` yet; add it beside the file. Until
a release has the rule engine, each one also needs a binary or image built from source
([step 1](#1-get-a-build-that-has-the-rule-engine)): a release ignores the variable.

- **systemd** (`deploy/systemd`). The unit reads `/etc/mqttd/mqttd.env` only when it
  starts, so setting the variable needs one restart; later edits to the file need only
  `systemctl reload mqttd`:

  ```sh
  sudo install -m 0640 -o root -g mqttd rules.toml /etc/mqttd/rules.toml
  echo 'MQTTD_RULES_FILE=/etc/mqttd/rules.toml' | sudo tee -a /etc/mqttd/mqttd.env
  sudo systemctl restart mqttd
  ```

- **Docker Compose** (`deploy/compose`). Put `rules.toml` in a `rules/` directory next to
  `compose.yaml`, and the variable and the mount in an overlay of your own, named
  explicitly on the command line as `compose.plaintext.yaml` is:

  ```yaml
  # compose.rules.yaml: docker compose -f compose.yaml -f compose.rules.yaml up -d
  services:
    mqttd-1: &rules
      environment:
        MQTTD_RULES_FILE: /etc/mqttd/rules/rules.toml
      volumes:
        - ./rules:/etc/mqttd/rules:ro
    mqttd-2: *rules
    mqttd-3: *rules
  ```

  Run it with `MQTTD_IMAGE` set to an image that has the rule engine. The brokers run as
  uid 65532, so the file must be readable by others (mode `0644`). Reload after an edit
  with `docker compose kill -s HUP mqttd-1 mqttd-2 mqttd-3`.
- **Kubernetes** (the Helm chart): a ConfigMap mounted through the chart's extra volume
  values ([KUBERNETES.md](KUBERNETES.md#rules)).

A rules file that calls [`jq`](#jq) needs its switch wherever `MQTTD_RULES_FILE` is set:
`MQTTD_RULES_JQ=1` in the same environment file, Compose overlay or `extraEnv`, on every
node, before the file that needs it arrives; under systemd it also needs the drop-in
([What jq needs from the host](#what-jq-needs-from-the-host)). A module a rules file
declares is shipped with it, into the same directory: beside `rules.toml` in
`/etc/mqttd/` (owned by root and readable by the `mqttd` group, as that file is), in the mounted `rules/` directory, or in
the same ConfigMap.

Each of these is read-only to the broker, which is right for a file you ship: keep
`[rules] admin_writers` empty with them. Writing rules through the admin API needs a
directory the broker owns ([Through the admin API](#through-the-admin-api)).

## Performance

Measured on one core of the development VM (`cargo bench -p mqtt-rules`, criterion,
one 60-byte JSON payload per message). Each figure is the time the engine's evaluation
adds to one publish, paid on the connection task:

| Case | Time per publish |
|---|---|
| Rules loaded, none selects the topic | 0.17 µs |
| `WHERE` rejects (JSON decode + compare) | 1.4 µs |
| `WHERE` passes, one republish | 1.8 µs |
| `SELECT *` with a `${.}` JSON republish | 6.3 µs |
| `FOREACH` over 10 elements, 10 republishes | 15.8 µs |

A 4-vCPU node carried 113k msg/s of QoS 0 in a 3-node cluster
([benchmarks/RIG2-RESULTS.md](benchmarks/RIG2-RESULTS.md)). At 1.8 µs per matching
publish, rule work on every one of those messages would take about 0.2 core, spread
across the connection tasks. These are microbenchmarks of the engine, not a cluster
benchmark. A derived message costs what any publish costs to route, so a rule that
doubles your message count doubles the routing load.

`jq`, modules and state did not move these figures for rules that use none of them. The
same five cases on an Apple M1 Pro (2026-10-12, not idle: load average 9 to 21; the
fastest of three alternating rounds), the commit before `jq` and state against the
`v1.2.0` tree: 86.4 and 85.9 ns, 751 and 756 ns, 1,399 and 1,401 ns, 3,749 and 3,715 ns,
6,342 and 6,435 ns, between 0.9% faster and 1.5% slower. That machine is faster per core
than the VM of the table, so compare the pairs, not the columns.

A [state](#state-what-a-rule-remembers) call adds about 0.4 to 0.5 µs to the evaluation
of a publish, and more when every worker thread calls the store at once, on one key
above all; the figures, the machine they were measured on and what was not measured are
under [What state costs](#what-state-costs). A rules file that calls no state function
pays nothing for them.

## Differences from EMQX

Verified against EMQX's rule engine source and documentation (emqx/emqx and
emqx/emqx-docs, release 6.2). Each row is a behaviour a rule written for EMQX could
notice, except the last two, which are what a rule written for mqttd could: conditions
EMQX fails on each message, and statements only mqttd accepts.

| | EMQX | mqttd |
|---|---|---|
| Republished messages | Re-enter the rule engine unless `direct_dispatch = true`; only a rule's own output is guarded, so two rules republishing into each other recurse until the publisher's process is killed; a republished message is routed before the message it came from | Re-enter it unless `direct_dispatch = true`, with the same guard, but a chain stops 32 republishes deep and shares the original's limits; the original is routed first, then the derived messages in EMQX's order ([Republished messages](#republished-messages)) |
| Actions | `republish`, `console`, data-integration sinks | `republish`, `console`. A sink reference is refused at load. |
| Events | 16 event topics (6.2+): `sys/alarm_activated`, `sys/alarm_deactivated`, `client/connected`, `client/disconnected`, `client/connack`, `client/ping`, `auth/check_authn_complete`, `auth/check_authz_complete`, `session/subscribed`, `session/unsubscribed`, `message/delivered`, `message/acked`, `message/dropped`, `message/delivery_dropped`, `message_transformation/failed`, `schema_validation/failed`; a wildcard filter such as `$events/client/+` selects every event it matches | The 12 client, session, authentication and message events (those, less the two alarm events and `message_transformation/failed` and `schema_validation/failed`), with EMQX's fields. A wildcard filter selects the ones it matches; one that matches none of them is refused at load |
| Message events | Raised by the subscriber's session (`delivered`, `acked`, `delivery_dropped`) and by the broker on the node that found no subscriber (`dropped`). The message keeps its publisher everywhere, on disk included. A session keeps its client's username and address while offline. `delivery_dropped` reasons `expired`, `no_local`, `subscription_filter`, `qos0_msg`, `queue_full`; nothing for a packet too large for its subscriber | The same events, fields and nodes ([Message events](#message-events)). A message read back from disk, or forwarded by a node running an older release, has lost its publisher: `from_clientid` and `from_username` are `undefined`. An offline session's `delivery_dropped` has no `username` or address. Reasons `expired`, `no_local`, `queue_full`, and mqttd's own `too_large`; an offline queue's `drop-oldest` eviction raises none. Rules chained through these events stop 32 republishes deep |
| `authz_source` | The source that decided: `file`, `built_in_database`, `http`, …, `superuser`, `default`, and `cache` for a decision its authorization cache answered | `file` or `default`: mqttd has the ACL file only, no superusers and no authorization cache |
| Data-integration sources (`$bridges/…`, `$sources/…`) | Yes | No: refused at load |
| Functions | 124 in the built-in reference, plus `jq`; every other export of `emqx_rule_funcs` is callable too | 120 of those 124, plus `jq`, plus 29 EMQX exports without documenting (150 in all), `kv_store_put`, `kv_store_get`, `kv_store_del`, `proc_dict_put`, `proc_dict_get` and `proc_dict_del` among them. `maptab_lookup`, `mongo_date`, `schema_encode`, `schema_decode`, `term_encode`/`term_decode` are refused at load. |
| `kv_store_put`, `kv_store_get`, `kv_store_del` | One table per node that grows until the node runs out of memory; a wrong argument count fails the rule on each message; the SQL test writes the node's real table | The same table, the same results and the same moment of effect (a `SELECT` field before the `WHERE`), but **bounded**: a key of at most 256 bytes and a value of at most 4 KiB as the rule engine writes them, 100,000 keys and 64 MiB unless `[state.kv_store]` says otherwise, under `rules.state_max_bytes`; past a bound the call fails the rule (`bad_key`, `value_too_large`, `namespace_full`, `store_full`, or `brownout` over the memory watermark), where EMQX would have stored the value. A wrong argument count fails the load, as for every function. A dry run (`--rule-test`, `--check-rules`, the admin API's rule test) works on an empty **scratch table** of its own and never writes the node's. `rules.state_max_bytes = 0` switches it off: a rules file that calls them then does not load. EMQX's current source scopes the table by the rule's EMQX namespace; mqttd has no such namespaces, so it is one table for the node ([EMQX's own](#emqxs-own-kv_store_-and-proc_dict_)) |
| `proc_dict_put`, `proc_dict_get`, `proc_dict_del` | The dictionary of the process that evaluates the rule: the client's connection process, for its publishes and what their rules republish, its events, the deliveries to it and its Will. It grows until the node runs out of memory. A session that outlives its connection keeps the process and the dictionary until it is resumed. A wrong argument count fails the rule on each message | The same results on one dictionary per client connection, for everything that connection evaluates, with two differences. **It is bounded:** 64 keys, and 64 KiB of keys and values as the rule engine writes them, counted against `rules.state_max_bytes`; past a bound the call fails the rule (`dictionary_full`, `store_full`, `brownout`), where EMQX would have stored the value. **It ends with the connection**, so three evaluations have no connection to run on and get an empty dictionary that is discarded afterwards, where EMQX's still see the client's: a Will's rules; an event about a session that has no connection (`delivery_dropped` for an offline session); `message/dropped` for a message a rule republished, or for a Will. A wrong argument count fails the load, as for every function. A dry run works on an empty scratch dictionary of its own, as each SQL test over EMQX's API does. `rules.state_max_bytes = 0` switches them off: a rules file that calls them then does not load ([EMQX's own](#emqxs-own-kv_store_-and-proc_dict_)) |
| The `kv_*` functions (mqttd-only extension) | None. `kv_get`, `kv_set`, `kv_set_once`, `kv_incr`, `kv_max`, `kv_min`, `kv_add`, `kv_del`, `kv_ttl`, `kv_held`, `kv_changed`, `kv_hll_add` and `kv_hll_count` are unknown functions: a rule that calls one is not created | Typed, expiring, bounded keys that a rule reads and writes during evaluation, in EMQX's evaluation order ([The state functions](#the-state-functions)). They do not share keys with `kv_store_*`, and `--check-rules` warns about a file that calls both. A rule that uses them does not port back to EMQX |
| `[state.<name>]` tables and the rule key `state` (mqttd-only extension) | Not EMQX configuration | A rules file may declare namespaces for `kv_*` keys, each with its consistency (`local`, or `eventual`: held by every node of the cluster), bounds, TTLs and eviction, and a rule names the one it uses with `state`; without it the rule has a namespace of its own ([Declaring a namespace](#declaring-a-namespace)). A rules file that has either does not load in EMQX |
| `$events/state/expired` (mqttd-only extension) | No such event: a `FROM` that names it is refused. `"$events/#"` selects EMQX's 16 event topics | Raised when a key of mqttd's own state passes its expiry ([When a key expires](#when-a-key-expires-eventsstateexpired)), with `namespace`, `key`, `value`, `type` and `expired_at`. Selected only by its exact name: `"$events/#"` and every other wildcard select what they select in EMQX, never this event, so a rule ported from EMQX is not sent it. At most `rules.state_expiry_per_sec` a second, late rather than dropped. In a cluster one member raises a key's event, exactly once while the cluster is stable and at least once around a change of members. EMQX's `kv_store` table has no expiry and raises none |
| `jq` | A NIF in the broker's own process: always on, with no limit on memory, output or stack, the broker's whole environment in `$ENV`, and a timeout that cannot stop a program inside one long C call | The same jq in a WebAssembly sandbox, with EMQX's results, tags and texts, but **off unless `rules.jq = true`** (a rules file that calls it then fails to load), and needing a host that allows executable memory. 64 MiB of memory, 4 MiB of stack, an output charged to the message's 1 MiB build budget, a 5 s bound on compiling a program, `$ENV` empty unless variables are listed in `rules.jq_env` (a ported rule that reads `$ENV.X` gets `null` until `X` is listed), a timeout that always stops the call and is never longer than `rules.function_max_ms` (10 s unless set) whatever `jq/3`'s third argument or a payload asks for, a wrong number of arguments refused at load instead of on each message; the last one or two digits of some transcendental functions differ (musl's libm against glibc's), `strptime` fails on `%z`, `strftime("%Z")` of a UTC time is `UTC` where EMQX's is `GMT`, and local time is UTC. Each limit fails the rule for that message, with its kind counted ([Limits of jq](#limits-of-jq-and-what-happens-at-each), [the whole table](#jq)) |
| Functions supplied as modules (mqttd-only extension) | None. A rules file with a `[functions.<name>]` table is not EMQX configuration | A rules file may declare WebAssembly modules, each pinned by its SHA-256, whose functions rules call; they run in the sandbox under time, memory, output and stack limits. A module cannot take the name of a built-in function or of any function of EMQX's rule engine, so it never changes what a rule written for EMQX means. A module is read only from under the rules file's directory, sees no file, socket or host function, the clock only with `clock = true` and only the environment variables `rules.functions_env` allows. A rules file that declares one does not load in EMQX ([Your own functions](#your-own-functions-functionsname)) |
| Regular expressions | Erlang `re`: PCRE2 10.47 (OTP 28) on bytes, compiled per call | PCRE2 10.46 on bytes, with OTP's compile options, match and depth limits and global-match loop: the same syntax and results ([above](#functions)). A match needing more than 64 MiB of backtracking memory is no match (OTP allows 20 GB); a pattern nesting parentheses more than 250 deep does not compile (OTP's limit is 10,000, though PCRE2's own workspace stops most such patterns below 2,000). A literal pattern is compiled once, when the file loads (one that does not compile warns), and a rules file holds at most 512 distinct ones, 256 KiB together. |
| `sprintf` `~p` / `~P` of a long list, map or non-printable binary | `io_lib_pretty` breaks it across lines once it reaches the line width (80 columns, or the field width) | Printed on one line (`~0p`, which never breaks, is the same in both) |
| `subbits` results Erlang has and this engine cannot hold | A bit string of any length | Fail the rule: a bit string that is not whole bytes |
| `id` | 32 upper-case hex digits, the first 16 the microsecond clock | The same format; only how the low 64 bits are built differs (per-process salt and counter), which no rule can observe |
| `client_attrs`, `mountpoint` | Client attributes, mountpoints | Always empty / absent |
| Namespaces (6.x) | Rules can be confined to a namespace | No namespaces |
| Unaliased computed field | Stored under a generated `_v_…` key | Stored under the expression's source text |
| Ack semantics | Rules run synchronously in the publisher's channel, in the `message.publish` hook, before the original is routed; a republish is routed inside that call. The PUBACK follows, but never waits for delivery or durability, and a republish's outcome never changes its reason code | A QoS ≥ 1 republish holds the publisher's PUBACK/PUBREC until its fate is known; the answer is still the original's own, and a failed republish is a failed action ([above](#delivery-guarantees-qos-0-1-and-2)) |
| A refused publish | Rules do not run on a publish refused by authorization, quota, publish caps, schema validation or message transformation. Only a hook running after the rule engine (ExHook, node rebalance) can refuse it afterwards, and then the republish has already been routed | The hub routes none of its derived messages (unless the refusal is a peer's, arriving later) |
| Limits on payload-driven work | None beyond the Erlang process's memory | A `FOREACH` iterates at most 10,000 elements; a function may build at most 1 MiB beyond its inputs, and integers past 64 bits draw on the same budget; an integer has at most 8192 bits (2,466 digits: a JSON payload with a longer one is not JSON to a rule, and arithmetic past it fails the rule); `map_put`/`mput` paths have at most 64 segments; timestamps must be renderable in every time zone; expressions at most 256 levels deep and nested at most 64 levels; a message makes at most 1,024 state calls ([The rules file](#the-rules-file)) |
| Where it runs | Every node, once per message at the node that received it; a forwarded copy does not run the publish hook. Rules are cluster-wide configuration | The same placement. Rules are a per-node file: each node runs the file it was given |
| `$SYS` messages | The broker's own `$SYS` messages run rules only with `rule_engine.ignore_sys_message = false` (default `true`). The default ACL denies only subscribing to `$SYS/#`, so a client may publish to `$SYS/x`, and that message runs rules whatever `ignore_sys_message` says (it checks only the flag the broker sets on its own) | Never run rules. Clients cannot publish to `$SYS`, except a Mosquitto bridge's `$SYS/broker/connection/<id>/state`, so a `FROM` on any other `$SYS` topic never matches. The broker publishes only opt-in rule statistics and trace there ([above](#watch-and-edit-rules-live)) |
| Rule statistics | The dashboard and the REST API | `/metrics`; with `sys_interval_secs`, `$SYS/brokers/<node>/rules/<id>`; `GET /admin/v1/rules` |
| Changing rules | The dashboard and the REST API, applied across the cluster | The rules file, reloaded; for a listed writer, the admin API writes that file, on the node it asks |
| Testing a rule | The dashboard's SQL test, which calls the real functions: a test of `kv_store_put` writes the node's table | `mqttd --rule-test` (the statement only; with `--sequence`, a timed list of messages through a statement or the whole rules file), or `POST /admin/v1/rules/test` (the statement and the rendered actions). Every one of them works on a scratch store and a scratch dictionary that are dropped afterwards: a state call in a test never touches the running rules' state |
| Conditions EMQX's runtime has no clause for (mqttd-only): a bare value as a condition or as an operand of `AND`/`OR`, `NOT IN`, `NOT` over `AND`/`OR`/`NOT`, a function that does not return a boolean, `AND`/`OR`/`NOT`/`IN` in `CASE x WHEN …` | The rule is created, with nothing said, and fails on each message that reaches the form (`failed`, `failed.exception`) (EMQX 6.3.1) | Evaluated: a condition passes exactly when it is the boolean `true`, `NOT IN` is the negation of `IN`. No rule that works in EMQX holds one of these, so none behaves differently here; a rule that relies on one does not port back to EMQX ([the table below](#conditions-emqx-fails-and-mqttd-evaluates), with the form to write for both) |
| Statements only mqttd accepts (mqttd-only extensions) | A parse error: the rule is not created (EMQX 6.3.1, rulesql 0.2.1) | Accepted, each with the meaning it has where EMQX allows it: `AND`, `OR`, `NOT`, `IN` and `NOT IN` outside `WHERE`/`INCASE`/`WHEN` (in `SELECT`, `DO`, a function argument, an array); a comparison in parentheses or in an array (`(a > 1) AS ok`); `CASE` inside a larger expression (`1 + CASE … END`); a keyword, `div`, `mod`, `true` or `false` as a path segment (`payload.from`, `payload.true`, which EMQX takes as `payload.'from'`); `true` or `false` as a path's head or an alias (`true.x`; `1 AS true` is created in EMQX and fails on every message, and is the key `true` here); `if` and `elsif`, which EMQX reserves and never uses, as names; field or index access on a computed value (`json_decode(payload).a`, `nth(1, l).b`); a name starting with `_`; a float literal with an exponent and no fraction (`1e5`, `10e5`) or with an `f`/`d` suffix (`1.5f`). Every statement EMQX accepts loads in mqttd; leave these out of a rule that must also load in EMQX. |

### Conditions EMQX fails and mqttd evaluates

A condition is what follows `WHERE`, `INCASE`, and the `WHEN` of a `CASE`. EMQX's grammar
takes any expression there; its runtime takes only a comparison, `x IN (…)`, a function
call, `true`, `false`, `AND` and `OR` of those, and `NOT` of a value, a comparison or a
function call. Anything else is created as a rule without a word and then fails on every
message that reaches it (probed on EMQX 6.3.1; counted `failed` and `failed.exception`).
mqttd evaluates all of it, with one reading: **a condition passes exactly when it is the
boolean `true`**.

So every rule that works in EMQX gives the same here, and the difference is one-way: a
rule written for mqttd that relies on a form below does not port back to EMQX. It loads
there and fails. `mqttd --check-rules` does not warn about these forms.

| Written in a condition | EMQX | mqttd | For a rule that must also run in EMQX |
|---|---|---|---|
| A bare value as the whole condition: `WHERE payload.flag`, `INCASE item`, `CASE WHEN flag THEN …`, `WHERE 1`, `WHERE 'true'`, `WHERE a + 1` | The rule fails on every message, even when the value is `true` | Passes when the value is the boolean `true`; false (`no_result`) for anything else | `payload.flag IN (true)` passes only the boolean, as mqttd's bare value does; `payload.flag = true` also passes the string `'true'` (a boolean against a string compares their text) |
| A bare value as an operand of `AND`/`OR`: `payload.flag AND …`, `… OR payload.flag` | The rule fails when the operand is reached: on the left, every message, before the right side runs; on the right, only the messages the left side lets through (`n > 5 AND flag` fails when `n` is above 5) | The operand reads as "not true" unless it is the boolean `true`. On the left of an `OR` that means going on to the right operand, its function calls and their effects included | The same: `payload.flag IN (true) AND …` |
| `x NOT IN (a, b)`, `NOT (x IN (a, b))` | The rule fails when it is reached, before `x` or the list is evaluated | The negation of `IN`; the list is evaluated whole, as for `IN` | `NOT contains(x, [a, b])`: `contains` matches exactly, as `IN` does, and evaluates the list whole |
| `NOT (a AND b)`, `NOT (a OR b)`, `NOT NOT a` | The rule fails when it is reached, before any of it is evaluated | Evaluated; `NOT` of anything but a boolean is `false`, as in EMQX | `NOT a OR NOT b`, `NOT a AND NOT b`; for a boolean `a`, `a = true` |
| A function that does not return a boolean: `WHERE abs(payload.x)`, `INCASE abs(item)`, `abs(payload.x) AND …`, `… AND abs(payload.x)` when reached | The rule fails (`failed.exception`). Only as a whole `CASE WHEN`, or on the right of its `AND`/`OR`, does EMQX go on to the next `WHEN` | "Not true": the condition is false (`no_result`), so as a whole `WHERE`/`INCASE` or on the right of an `AND` only the counter differs; on the left of an `OR` the right operand runs | A comparison: `abs(payload.x) > 0` |
| `AND`, `OR`, `NOT` or `IN` as the `WHEN` of a `CASE` with an operand: `CASE x WHEN y IN (1, 2) THEN …` | The rule fails in the `WHEN` that is reached: that `WHEN` is a value to match `x` against, and only a comparison is a value there | The `WHEN` is its boolean, matched against `x` | A `CASE WHEN <condition> THEN …` |

`TRUE` and `FALSE` in capitals are not in this table: they are field names in both
engines, with the same result ([Gotchas](#gotchas)). As a whole condition, `WHERE TRUE`
is the first row's bare value: a field, which is not the boolean `true`.

`CASE x WHEN v THEN …` itself is evaluated as EMQX evaluates it: `v`, then `x`, again for
each `WHEN` it comes to ([When a call runs](#state-what-a-rule-remembers)).

## Migrating rules from EMQX

The EMQX converter translates the rule engine:

```sh
scripts/migrate/from-emqx.py emqx.conf --out-config mqttd.toml --out-rules rules.toml
mqttd --check-rules rules.toml
```

Each rule's SQL is carried verbatim with its `republish` and `console` actions. A sink
action is dropped with a `TODO(migrate)` line, and its rule stays live with its other
actions: a rule left with none runs and produces nothing, so give it a `republish` (and a
consumer, [INTEGRATION.md](INTEGRATION.md)) or delete it. A rule that selects a
data-bridge source or an event mqttd does not raise, or calls a function it does not
implement, is written **commented out** with the reason, so the file still loads.

**A rule that calls `kv_store_*` or `proc_dict_*` is carried live**, with a `TODO(migrate)`
line above it that says what differs here: the bounds (EMQX's table and dictionaries
have none), and for `proc_dict_*` the evaluations that get an empty dictionary
([EMQX's own](#emqxs-own-kv_store_-and-proc_dict_)). Nothing needs switching on: rule
state is on unless `rules.state_max_bytes` is `0`, and a file that calls these then
does not load. A rule that grew EMQX's table without end meets `namespace_full` here at
100,000 keys: set `[state.kv_store]` `max_keys` for what it really holds, or
`eviction = "lru"` if it is a cache.

**A rule that calls `jq` is commented out too**, although mqttd has `jq`: it is off by
default, and one call in a file that is loaded all-or-nothing would keep every other rule
from loading. Its `TODO(migrate)` line says what to do. In full:

1. Set `[rules] jq = true` on every node, and give the host what it needs
   ([What jq needs from the host](#what-jq-needs-from-the-host): under the shipped
   systemd unit, `MemoryDenyWriteExecute=false`).
2. EMQX's `rule_engine.jq_function_default_timeout` is not converted; it is reported.
   Set `[rules] jq_default_timeout_ms` (milliseconds; the default is EMQX's ten seconds).
   No call runs longer than `[rules] function_max_ms` (ten seconds unless set), so a
   rule whose `jq/3` names a longer timeout, or takes it from the payload, is cut there.
3. List in `[rules] jq_env` every variable your programs read through `$ENV` or `env`:
   EMQX shows a program the broker's whole environment, mqttd none unless listed.
4. Uncomment the rule and run `mqttd --check-rules`, with the switch on, on a host like
   the broker's.
5. Read [what differs from EMQX](#jq) once: programs that lean on unbounded memory or
   output, on `strptime` with `%z`, or on the last digit of `tgamma` or `cbrt` will
   notice.

The CI
fixture's rules are written here in the shape EMQX documents, one for each construct the
converter has to read or refuse, and its header says which is which
([MIGRATION.md](MIGRATION.md#emqx--mqttd)).
