//! Which release's default limits a node runs, decided once per cluster, and the limits
//! it resolves to ([ADR 0041](../../../docs/adr/0041-resource-governance.md), 0041-T21a).
//!
//! ADR 0041's 2026-11-19 and 2026-12-15 amendments give an install created by 1.4.0 or
//! later different defaults from an upgraded one. This module decides which column a node
//! runs and resolves every limit from it in one place, so no store arm can read a limit the
//! others do not (issue #241's "wired into two of the three" class).
//!
//! **The record is the cluster id.** A founder that mints an id for an empty data directory
//! appends [`Defaults::V1_4`]'s suffix (`<32 hex>-1.4`). Every joiner adopts the whole
//! string over gossip and persists it, a 1.3.0 node included: the id is an opaque string on
//! the wire, on disk and in every comparison (ADR 0054). So one founding decides for the
//! cluster, and a node that joins later takes its peers' answer. An id is never rewritten.
//!
//! **Pending.** A node with seeds and no persisted id opens its stores and sets its limits
//! before gossip tells it the cluster id. Until then it is [`Applied::Pending`].
//!
//! **The rule for the stages that make the columns differ (T20, T21b-d).** In T21a both
//! columns are today's values, so nothing changes yet. When they differ:
//! - while pending, an unset bound takes the TIGHTER of its 1.3 and 1.4 values for the
//!   store mode;
//! - once the record is known, a bound only ever loosens: one that cuts held data (a queue
//!   or backlog count or byte bound) loosens live, because sessions move between nodes; a
//!   refusal threshold (a watermark, the free-space floor, the ingress pool) loosens live or
//!   at the next boot; a value fixed when a store opens (redb's cache) keeps its pending
//!   value until the next boot, and `/statusz` says so;
//! - every 1.4 value must be safe in memory mode: a memory-store joiner adopts a 1.4 id.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::RwLock;

use mqtt_config::Config;
use mqtt_storage::{OverflowPolicy, QueueLimits};
use tracing::{info, warn};

use crate::hub::SubscriberLimits;

/// Which release's default limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Defaults {
    /// 1.3.0's defaults: an install that existed before 1.4.0, or one nothing marks as new.
    V1_3,
    /// The defaults of an install created by 1.4.0 or later.
    V1_4,
}

impl Defaults {
    /// The name `/statusz`, the logs and `limits.defaults` use.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::V1_3 => "1.3",
            Self::V1_4 => "1.4",
        }
    }

    /// The value of a validated `limits.defaults`.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "1.3" => Some(Self::V1_3),
            "1.4" => Some(Self::V1_4),
            _ => None,
        }
    }

    /// What a founder appends to the id it mints for this column.
    #[must_use]
    pub const fn mint_suffix(self) -> &'static str {
        match self {
            Self::V1_3 => "",
            Self::V1_4 => "-1.4",
        }
    }
}

/// The column a cluster id records. `<hex>-<major>.<minor>` with a version of 1.4 or later
/// is [`Defaults::V1_4`] (a newer release's suffix reads as the newest column this build
/// knows); anything else, an untagged 1.3.0 id included, is [`Defaults::V1_3`]. Never by
/// length: test fixtures and hand-made ids are not 32 characters.
#[must_use]
pub fn classify_cluster_id(id: &str) -> Defaults {
    let Some((hex, version)) = id.rsplit_once('-') else {
        return Defaults::V1_3;
    };
    if hex.is_empty() || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Defaults::V1_3;
    }
    let Some((major, minor)) = version.split_once('.') else {
        return Defaults::V1_3;
    };
    let number = |s: &str| {
        (!s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
            .then(|| s.parse::<u32>().ok())
            .flatten()
    };
    match (number(major), number(minor)) {
        (Some(major), Some(minor)) if (major, minor) >= (1, 4) => Defaults::V1_4,
        _ => Defaults::V1_3,
    }
}

/// Where a known column came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    /// `limits.defaults`.
    Setting,
    /// The cluster id.
    Cluster,
}

/// The column this node applies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Applied {
    /// No setting and no cluster id yet: a joiner before its first adoption.
    Pending,
    /// The column, and where it came from.
    Known(Defaults, Source),
}

impl Applied {
    /// `"pending"`, `"1.3"` or `"1.4"`.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Known(d, _) => d.as_str(),
        }
    }

    /// `"setting"` or `"cluster"`; `None` while pending.
    #[must_use]
    pub const fn source_label(self) -> Option<&'static str> {
        match self {
            Self::Pending => None,
            Self::Known(_, Source::Setting) => Some("setting"),
            Self::Known(_, Source::Cluster) => Some("cluster"),
        }
    }
}

/// The column from `limits.defaults` and the cluster id: the setting wins, then the id,
/// else pending.
#[must_use]
pub fn generation(setting: Option<Defaults>, cluster_id: Option<&str>) -> Applied {
    match (setting, cluster_id) {
        (Some(d), _) => Applied::Known(d, Source::Setting),
        (None, Some(id)) => Applied::Known(classify_cluster_id(id), Source::Cluster),
        (None, None) => Applied::Pending,
    }
}

/// `Some((setting, recorded))` when this node runs `limits.defaults` and the cluster id
/// records another column: a node without the setting would run the other one.
#[must_use]
pub fn setting_disagrees(applied: Applied, cluster_id: &str) -> Option<(Defaults, Defaults)> {
    let Applied::Known(set, Source::Setting) = applied else {
        return None;
    };
    let recorded = classify_cluster_id(cluster_id);
    (recorded != set).then_some((set, recorded))
}

/// `limits.defaults` as configured (validated by `Config::validate`).
#[must_use]
pub fn setting(config: &Config) -> Option<Defaults> {
    config.limits.defaults.as_deref().and_then(Defaults::parse)
}

/// The entries that make a data directory hold store state: the four redb stores, a
/// sharded replica store's files and a segment-log replica store. A restore refuses a
/// directory holding any of them (`backup::require_fresh_data_dir`).
#[must_use]
pub fn store_state_entries() -> Vec<String> {
    use mqtt_cluster::cluster_log::{replica_log, shard_file_name, R_MAX_SHARDS};
    crate::store_watch::STORE_FILES
        .iter()
        .map(|(_, file)| (*file).to_string())
        .chain((0..R_MAX_SHARDS).map(shard_file_name))
        .chain(std::iter::once(replica_log::LOG_DIR.to_string()))
        .collect()
}

/// What makes `dir` an existing install rather than a new one, or `None` when it holds
/// nothing of the kind: any [`store_state_entries`] entry, the `node-id` stamp, or what an
/// interrupted or finished import from redb to the segment log leaves (`replicas-log`'s
/// staging directory, `*.imported` files). `cluster-id`, `gossip-seq`, `restored-from`,
/// probe directories and anything else do not count. A stat that fails counts as state:
/// a directory this cannot read is not proven new.
///
/// It must be asked before the founder's `cluster-id` and `guard_data_dir`'s `node-id`
/// are written, which is why it runs before the cluster identity is loaded.
#[must_use]
pub fn install_state(dir: &Path) -> Option<String> {
    use mqtt_cluster::cluster_log::{shard_file_name, R_LEGACY_FILE, R_MAX_SHARDS};
    let imported: BTreeSet<String> = std::iter::once(R_LEGACY_FILE.to_string())
        .chain((0..R_MAX_SHARDS).map(shard_file_name))
        .map(|f| format!("{f}.imported"))
        .collect();
    let mut names: Vec<String> = std::iter::once("node-id".to_string())
        .chain(store_state_entries())
        .chain(imported)
        .collect();
    names.push(format!(
        "{}.importing",
        mqtt_cluster::cluster_log::replica_log::LOG_DIR
    ));
    for name in names {
        match dir.join(&name).try_exists() {
            Ok(false) => {}
            Ok(true) => return Some(name),
            Err(e) => return Some(format!("{name} (cannot stat: {e})")),
        }
    }
    None
}

/// The column a founder records when it mints a cluster id, and why.
///
/// - `limits.defaults`, when set;
/// - when restoring (`restoring` is `Some`), the backup's cluster id: its column, or 1.3
///   when the backup names none;
/// - with no data directory, 1.3: nothing marks a new install, and an in-memory founder
///   mints on every boot;
/// - a data directory already holding install state ([`install_state`]), 1.3: an existing
///   install whose `cluster-id` was lost keeps 1.3's defaults;
/// - otherwise, an empty data directory: 1.4.
#[must_use]
pub fn founding_defaults(
    setting: Option<Defaults>,
    restoring: Option<Option<Defaults>>,
    data_dir: Option<&Path>,
) -> (Defaults, String) {
    if let Some(d) = setting {
        return (d, "limits.defaults".to_string());
    }
    if let Some(from_backup) = restoring {
        return match from_backup {
            Some(d) => (d, "the restored backup's cluster id".to_string()),
            None => (
                Defaults::V1_3,
                "the restored backup names no cluster id".to_string(),
            ),
        };
    }
    let Some(dir) = data_dir else {
        return (
            Defaults::V1_3,
            "no data directory records a new install".to_string(),
        );
    };
    match install_state(dir) {
        Some(what) => (
            Defaults::V1_3,
            format!("the data directory already holds {what}"),
        ),
        None => (Defaults::V1_4, "an empty data directory".to_string()),
    }
}

/// The column a backup's exports record, from their cluster ids: `Some(1.4)` when any
/// export's id records 1.4, `Some(1.3)` when ids are present and none does, `None` when no
/// export can be read or none names a cluster. A set naming several clusters is refused
/// later by the restore itself; this only picks the column to found with.
#[must_use]
pub fn backup_defaults(from: &Path) -> Option<Defaults> {
    match crate::backup::backup_cluster_ids(from) {
        Ok(ids) if ids.is_empty() => None,
        Ok(ids) => Some(
            if ids
                .keys()
                .any(|id| classify_cluster_id(id) == Defaults::V1_4)
            {
                Defaults::V1_4
            } else {
                Defaults::V1_3
            },
        ),
        Err(e) => {
            warn!(
                error = %e,
                "restore: cannot read the backup's cluster ids before founding; the restored \
                 cluster records the 1.3 defaults unless limits.defaults says otherwise"
            );
            None
        }
    }
}

/// The column this node applies, shared with `/statusz` and the restore. A pending node
/// moves to the cluster's column when its id is adopted ([`Self::resolve_on_adoption`]).
#[derive(Debug)]
pub struct DefaultsState {
    applied: RwLock<Applied>,
}

impl DefaultsState {
    /// Start at `applied`.
    #[must_use]
    pub fn new(applied: Applied) -> Self {
        Self {
            applied: RwLock::new(applied),
        }
    }

    /// The column applied now.
    #[must_use]
    pub fn get(&self) -> Applied {
        *self
            .applied
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// A pending node learned the cluster id: apply its column and return it. `None` when
    /// the node was not pending (a setting or a known id decided at startup).
    pub fn resolve_on_adoption(&self, cluster_id: &str) -> Option<Applied> {
        let mut applied = self
            .applied
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if *applied != Applied::Pending {
            return None;
        }
        *applied = Applied::Known(classify_cluster_id(cluster_id), Source::Cluster);
        Some(*applied)
    }
}

/// Which store the node runs. The same predicate picks `start_hub`'s arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreMode {
    /// The durable store (the default), standalone or clustered, with or without a data
    /// directory.
    Durable,
    /// `MQTTD_DURABLE_SESSIONS=0` with a data directory: sessions in `sessions.redb`.
    DataDir,
    /// `MQTTD_DURABLE_SESSIONS=0` with no data directory.
    Memory,
}

impl StoreMode {
    /// The mode `config` selects.
    #[must_use]
    pub fn of(config: &Config) -> Self {
        if config.durable.enabled {
            Self::Durable
        } else if config.node.data_dir.is_some() {
            Self::DataDir
        } else {
            Self::Memory
        }
    }
}

/// Every limit the defaults columns can touch, resolved once at startup.
#[derive(Debug, Clone)]
pub struct EffectiveLimits {
    /// The column these values were resolved for.
    pub applied: Applied,
    /// The store they were resolved for.
    pub mode: StoreMode,
    /// The per-session offline queue bound the store enforces. On the durable store this
    /// is its built-in bound: it does not read `limits.max_queued_messages` or
    /// `limits.queue_overflow` until 0041-T20.
    pub queue: QueueLimits,
    /// The per-subscriber in-memory bounds every hub shard gets.
    pub subscriber: SubscriberLimits,
    /// Whether a persistent session past its backlog bound reads back from its log.
    pub backlog_read_back: bool,
    /// The disk watermark (`[durable] store_max_bytes`); applied only with a data directory.
    pub store_max_bytes: Option<u64>,
    /// The memory watermark (`limits.memory_max_bytes`); it also sizes the ingress pool.
    pub memory_max_bytes: Option<u64>,
}

/// Resolve every limit for `mode` under the column `applied`. An explicit setting always
/// wins over either column. In T21a the two columns and pending give the same values.
///
/// # Errors
/// A value that cannot be applied: a zero memory watermark, a zero disk watermark with a
/// data directory, a count that does not fit this platform's `usize`.
pub fn resolve(
    config: &Config,
    mode: StoreMode,
    applied: Applied,
) -> Result<EffectiveLimits, String> {
    let queue = if mode == StoreMode::Durable {
        if config.limits.max_queued_messages.is_some() || config.limits.queue_overflow.is_some() {
            warn!(
                max_queued_messages = ?config.limits.max_queued_messages,
                queue_overflow = ?config.limits.queue_overflow,
                "limits.max_queued_messages and limits.queue_overflow are NOT applied on the \
                 durable store yet: it keeps its built-in bound of 100,000 messages per session, \
                 dropping the oldest, until ADR 0041 0041-T20"
            );
        }
        QueueLimits::default()
    } else {
        queue_limits(config)?
    };
    let subscriber = subscriber_limits(config)?;
    let backlog_read_back = backlog_read_back(config, mode != StoreMode::Memory);
    let store_max_bytes = match config.durable.store_max_bytes {
        // A configured zero is meaningless (it would brown out immediately). Refused only
        // where the watermark runs, as before.
        Some(0) if config.node.data_dir.is_some() => {
            return Err("store_max_bytes must be a positive integer".into())
        }
        other => other,
    };
    let memory_max_bytes = match config.limits.memory_max_bytes {
        // A configured zero would brown out immediately and never recover.
        Some(0) => return Err("memory_max_bytes must be a positive integer".into()),
        other => other,
    };
    Ok(EffectiveLimits {
        applied,
        mode,
        queue,
        subscriber,
        backlog_read_back,
        store_max_bytes,
        memory_max_bytes,
    })
}

/// The conversions [`resolve`] runs that can fail on a config `Config::validate` accepted,
/// for the reload precheck and `--check-config`. Needs no data directory and no column.
///
/// # Errors
/// The first value that cannot be converted.
pub fn precheck(config: &Config) -> Result<(), String> {
    queue_limits(config)?;
    subscriber_limits(config)?;
    Ok(())
}

/// Whether a persistent session past its backlog bound reads back from its log
/// (`limits.backlog_overflow`, ADR 0041 0041-T19) on a store whose default is `default`.
/// `validate()` already constrains the value to drop-oldest|read-back.
fn backlog_read_back(config: &Config, default: bool) -> bool {
    let on = match config.limits.backlog_overflow.as_deref() {
        Some("read-back") => true,
        Some("drop-oldest") => false,
        _ => default,
    };
    info!(
        backlog_overflow = if on { "read-back" } else { "drop-oldest" },
        "persistent sessions past the flow-control backlog bound"
    );
    on
}

fn queue_limits(config: &Config) -> Result<QueueLimits, String> {
    let mut limits = QueueLimits::default();
    if let Some(max) = config.limits.max_queued_messages {
        limits.max_messages = usize::try_from(max)
            .map_err(|_| format!("limits.max_queued_messages is too large: {max}"))?;
    }
    // `validate()` already constrains the enum to drop-oldest|reject-newest; the fallthrough
    // stays as defence in depth.
    if let Some(raw) = &config.limits.queue_overflow {
        limits.overflow = match raw.as_str() {
            "drop-oldest" => OverflowPolicy::DropOldest,
            "reject-newest" => OverflowPolicy::RejectNewest,
            other => {
                return Err(format!(
                    "limits.queue_overflow must be drop-oldest or reject-newest, got {other:?}"
                ))
            }
        };
    }
    info!(
        max_queued_messages = limits.max_messages,
        overflow = ?limits.overflow,
        "offline session queues bounded"
    );
    Ok(limits)
}

/// The per-subscriber **in-memory** bounds (issue #241, ADR 0041 T10): the flow-control
/// backlog's two dimensions, the outbound channel's byte bound, and the in-flight-window
/// ceiling.
///
/// Ranges are refused in `Config::validate()` — which startup, `--check-config` and the
/// reload precheck all run — so what remains here is the width conversion, which can only
/// fail on a 32-bit target, and the operator-facing log line.
///
/// Nothing here bounds disk: the durable per-session queue is [`queue_limits`]'s business
/// (`MQTTD_MAX_QUEUED_MESSAGES` / `MQTTD_QUEUE_OVERFLOW`), and the aggregate disk bound is
/// the `MQTTD_STORE_MAX_BYTES` watermark.
fn subscriber_limits(config: &Config) -> Result<SubscriberLimits, String> {
    let mut limits = SubscriberLimits::default();
    if let Some(n) = config.limits.max_backlog_messages {
        limits.max_backlog_messages = usize::try_from(n)
            .map_err(|_| format!("limits.max_backlog_messages is too large: {n}"))?;
    }
    for (field, raw, slot) in [
        (
            "limits.max_backlog_bytes",
            config.limits.max_backlog_bytes,
            &mut limits.max_backlog_bytes,
        ),
        (
            "limits.max_outbound_bytes",
            config.limits.max_outbound_bytes,
            &mut limits.max_outbound_bytes,
        ),
    ] {
        if let Some(n) = raw {
            *slot = Some(usize::try_from(n).map_err(|_| format!("{field} is too large: {n}"))?);
        }
    }
    // Guarded like its three siblings: an unset config must keep the struct default, not
    // overwrite it with None. No behaviour difference today (both are None), but the change's
    // load-bearing defaults argument is "unset == today's behaviour", and an unconditional
    // assignment quietly makes that depend on the two defaults staying equal forever.
    if let Some(n) = config.limits.max_inflight_messages {
        limits.max_inflight_messages = Some(n);
    }
    info!(
        max_backlog_messages = limits.max_backlog_messages,
        max_backlog_bytes = ?limits.max_backlog_bytes,
        max_outbound_bytes = ?limits.max_outbound_bytes,
        max_inflight_messages = ?limits.max_inflight_messages,
        "per-subscriber in-memory bounds (RAM per online subscriber; disk is bounded \
         separately by max_queued_messages and store_max_bytes)"
    );
    // A byte cap under one maximum-size message means ONE such message evicts the whole
    // backlog — already-acked messages, shed without telling the publisher. Legal, and
    // occasionally intended, but it must not be an accident: warn rather than refuse,
    // because the operator who wants a very small budget is entitled to it.
    //
    // The comparison MUST use the EFFECTIVE ceiling, not `config.limits.max_packet_size`:
    // that field is `None` unless the operator sets it, while the ceiling actually enforced
    // is `WireLimits::default().max_packet_size` (1 MiB). Gating on the raw Option meant this
    // warning could not fire in the DEFAULT configuration — i.e. in every deployment that had
    // not already thought about packet size — which is precisely the operator this warning
    // exists for, and six documents promised it as the mitigation for this change's sharpest
    // edge.
    let effective_packet_size = u64::from(crate::conn::WireLimits::default().max_packet_size);
    let effective_packet_size = config
        .limits
        .max_packet_size
        .unwrap_or(effective_packet_size);
    if let Some(cap) = limits.max_backlog_bytes {
        if u64::try_from(cap).is_ok_and(|c| c < effective_packet_size) {
            warn!(
                max_backlog_bytes = cap,
                max_packet_size = effective_packet_size,
                max_packet_size_is_default = config.limits.max_packet_size.is_none(),
                "the backlog byte cap is smaller than one maximum-size packet: a single large \
                 message will evict the whole backlog, so already-acked messages will be shed \
                 routinely (MQTTD_MAX_INFLIGHT_MESSAGES bounds memory without dropping anything)"
            );
        }
    }
    Ok(limits)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cluster_id_records_1_4_only_by_a_version_suffix_of_1_4_or_later() {
        let untagged = "0123456789abcdef0123456789abcdef";
        assert_eq!(classify_cluster_id(untagged), Defaults::V1_3, "a 1.3.0 id");
        assert_eq!(
            classify_cluster_id(&format!("{untagged}-1.4")),
            Defaults::V1_4
        );
        assert_eq!(classify_cluster_id("0123456789abcdef"), Defaults::V1_3);
        assert_eq!(classify_cluster_id("aaaa"), Defaults::V1_3);
        assert_eq!(classify_cluster_id(""), Defaults::V1_3);
        // Versions compare as numbers: 1.10 is newer than 1.9, and a newer release's
        // suffix reads as the newest column this build knows.
        assert_eq!(classify_cluster_id("abc-1.10"), Defaults::V1_4);
        assert_eq!(classify_cluster_id("abc-2.0"), Defaults::V1_4);
        assert_eq!(classify_cluster_id("abc-1.3"), Defaults::V1_3);
        assert_eq!(classify_cluster_id("abc-0.9"), Defaults::V1_3);
        // Not the grammar: a non-hex prefix, a malformed version.
        assert_eq!(classify_cluster_id("prod-eu-2.1"), Defaults::V1_3);
        assert_eq!(classify_cluster_id("-1.4"), Defaults::V1_3);
        assert_eq!(classify_cluster_id("abc-1.4x"), Defaults::V1_3);
        assert_eq!(classify_cluster_id("abc-1."), Defaults::V1_3);
        assert_eq!(classify_cluster_id("abc-1.4.0"), Defaults::V1_3);
        assert_eq!(classify_cluster_id("abc-+1.4"), Defaults::V1_3);
        // What a founder mints is what classifies.
        for d in [Defaults::V1_3, Defaults::V1_4] {
            assert_eq!(
                classify_cluster_id(&format!("{untagged}{}", d.mint_suffix())),
                d
            );
        }
    }

    #[test]
    fn the_setting_wins_then_the_cluster_id_else_pending() {
        let tagged = "abc-1.4";
        assert_eq!(generation(None, None), Applied::Pending);
        assert_eq!(
            generation(None, Some(tagged)),
            Applied::Known(Defaults::V1_4, Source::Cluster)
        );
        assert_eq!(
            generation(None, Some("abc")),
            Applied::Known(Defaults::V1_3, Source::Cluster)
        );
        assert_eq!(
            generation(Some(Defaults::V1_3), Some(tagged)),
            Applied::Known(Defaults::V1_3, Source::Setting)
        );
        assert_eq!(
            generation(Some(Defaults::V1_4), None),
            Applied::Known(Defaults::V1_4, Source::Setting)
        );
        let mut cfg = Config::default();
        assert_eq!(setting(&cfg), None);
        cfg.limits.defaults = Some("1.4".into());
        assert_eq!(setting(&cfg), Some(Defaults::V1_4));
        assert_eq!(Applied::Pending.label(), "pending");
        assert_eq!(Applied::Pending.source_label(), None);
        assert_eq!(
            Applied::Known(Defaults::V1_4, Source::Cluster).source_label(),
            Some("cluster")
        );
    }

    #[test]
    fn a_pending_node_takes_the_column_of_the_id_it_adopts_once() {
        let state = DefaultsState::new(Applied::Pending);
        assert_eq!(
            state.resolve_on_adoption("abc-1.4"),
            Some(Applied::Known(Defaults::V1_4, Source::Cluster))
        );
        assert_eq!(state.resolve_on_adoption("abc"), None, "decided once");
        assert_eq!(state.get(), Applied::Known(Defaults::V1_4, Source::Cluster));
        let set = DefaultsState::new(Applied::Known(Defaults::V1_3, Source::Setting));
        assert_eq!(
            set.resolve_on_adoption("abc-1.4"),
            None,
            "the setting holds"
        );
        assert_eq!(set.get(), Applied::Known(Defaults::V1_3, Source::Setting));
    }

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let dir =
            std::env::temp_dir().join(format!("mqttd-limit-defaults-{}-{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Only store state and the node-id stamp make a directory an existing install; the
    /// files written before or beside them do not.
    #[test]
    fn only_a_setting_that_differs_from_the_id_disagrees() {
        let setting = |d| Applied::Known(d, Source::Setting);
        assert_eq!(
            setting_disagrees(setting(Defaults::V1_3), "abc-1.4"),
            Some((Defaults::V1_3, Defaults::V1_4))
        );
        assert_eq!(
            setting_disagrees(setting(Defaults::V1_4), "abc"),
            Some((Defaults::V1_4, Defaults::V1_3))
        );
        assert_eq!(setting_disagrees(setting(Defaults::V1_4), "abc-1.4"), None);
        assert_eq!(setting_disagrees(setting(Defaults::V1_3), "abc"), None);
        // The id decided, or nothing has: nothing to disagree with.
        assert_eq!(
            setting_disagrees(Applied::Known(Defaults::V1_3, Source::Cluster), "abc-1.4"),
            None
        );
        assert_eq!(setting_disagrees(Applied::Pending, "abc-1.4"), None);
    }

    #[test]
    fn install_state_counts_store_files_and_the_node_stamp_only() {
        let dir = temp_dir("state");
        assert_eq!(install_state(&dir), None, "an empty directory");
        for not_state in ["cluster-id", "gossip-seq", "restored-from", "lost+found"] {
            std::fs::write(dir.join(not_state), "x").unwrap();
        }
        std::fs::create_dir_all(dir.join(".barrier-probe")).unwrap();
        std::fs::create_dir_all(dir.join(".shard-calibration")).unwrap();
        assert_eq!(
            install_state(&dir),
            None,
            "files that are not install state"
        );

        let mut entries: Vec<String> = vec!["node-id".into()];
        entries.extend(store_state_entries());
        entries.push("replicas.redb.imported".into());
        entries.push(format!(
            "{}.imported",
            mqtt_cluster::cluster_log::shard_file_name(3)
        ));
        entries.push("replicas-log.importing".into());
        assert!(entries.iter().any(|e| e == "sessions.redb"));
        assert!(entries.iter().any(|e| e == "replicas-log"));
        for entry in &entries {
            let path = dir.join(entry);
            std::fs::write(&path, "x").unwrap();
            assert_eq!(install_state(&dir).as_deref(), Some(entry.as_str()));
            std::fs::remove_file(&path).unwrap();
        }
        assert_eq!(install_state(&dir), None);
        // An entry that cannot be examined is not proven absent: a `node-id` that is a
        // symlink to itself fails its stat (ELOOP), and counts as state.
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(dir.join("node-id"), dir.join("node-id")).unwrap();
            let what = install_state(&dir).expect("an unreadable entry counts as state");
            assert!(what.starts_with("node-id (cannot stat: "), "{what}");
            std::fs::remove_file(dir.join("node-id")).unwrap();
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_founder_records_1_4_only_for_an_empty_data_directory_or_when_told() {
        let dir = temp_dir("founding");
        let (d, why) = founding_defaults(None, None, Some(&dir));
        assert_eq!(
            (d, why.as_str()),
            (Defaults::V1_4, "an empty data directory")
        );
        std::fs::write(dir.join("node-id"), "a").unwrap();
        let (d, why) = founding_defaults(None, None, Some(&dir));
        assert_eq!(
            d,
            Defaults::V1_3,
            "an existing install that lost its cluster-id"
        );
        assert!(why.contains("node-id"), "{why}");
        assert_eq!(founding_defaults(None, None, None).0, Defaults::V1_3);
        // The setting wins both ways.
        assert_eq!(
            founding_defaults(Some(Defaults::V1_4), None, None).0,
            Defaults::V1_4
        );
        assert_eq!(
            founding_defaults(Some(Defaults::V1_3), Some(Some(Defaults::V1_4)), None).0,
            Defaults::V1_3
        );
        // A restore takes the backup's column, whatever the (fresh) directory says.
        std::fs::remove_file(dir.join("node-id")).unwrap();
        assert_eq!(
            founding_defaults(None, Some(Some(Defaults::V1_3)), Some(&dir)).0,
            Defaults::V1_3
        );
        assert_eq!(
            founding_defaults(None, Some(Some(Defaults::V1_4)), Some(&dir)).0,
            Defaults::V1_4
        );
        assert_eq!(
            founding_defaults(None, Some(None), Some(&dir)).0,
            Defaults::V1_3,
            "a backup naming no cluster"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn store_mode_follows_the_start_hub_arm() {
        let mut cfg = Config::default();
        assert_eq!(
            StoreMode::of(&cfg),
            StoreMode::Durable,
            "durable is the default"
        );
        cfg.node.data_dir = Some("/tmp/x".into());
        assert_eq!(StoreMode::of(&cfg), StoreMode::Durable);
        cfg.durable.enabled = false;
        assert_eq!(StoreMode::of(&cfg), StoreMode::DataDir);
        cfg.node.data_dir = None;
        assert_eq!(StoreMode::of(&cfg), StoreMode::Memory);
    }

    /// T21a changes no value: pending and both columns resolve alike in every mode, and
    /// the durable store reports the bound it enforces, not a setting it ignores.
    #[test]
    fn every_column_resolves_to_todays_limits_in_every_mode() {
        let columns = [
            Applied::Pending,
            Applied::Known(Defaults::V1_3, Source::Cluster),
            Applied::Known(Defaults::V1_4, Source::Cluster),
            Applied::Known(Defaults::V1_4, Source::Setting),
        ];
        for mode in [StoreMode::Durable, StoreMode::DataDir, StoreMode::Memory] {
            let mut cfg = Config::default();
            cfg.limits.max_queued_messages = Some(42);
            cfg.limits.queue_overflow = Some("reject-newest".into());
            cfg.limits.memory_max_bytes = Some(1 << 30);
            cfg.durable.store_max_bytes = Some(1 << 33);
            for applied in columns {
                let e = resolve(&cfg, mode, applied).unwrap();
                assert_eq!(e.applied, applied);
                assert_eq!(e.mode, mode);
                if mode == StoreMode::Durable {
                    assert_eq!(e.queue.max_messages, QueueLimits::default().max_messages);
                    assert_eq!(e.queue.overflow, OverflowPolicy::DropOldest);
                } else {
                    assert_eq!(e.queue.max_messages, 42);
                    assert_eq!(e.queue.overflow, OverflowPolicy::RejectNewest);
                }
                assert_eq!(e.subscriber, SubscriberLimits::default());
                assert_eq!(e.backlog_read_back, mode != StoreMode::Memory);
                assert_eq!(e.store_max_bytes, Some(1 << 33));
                assert_eq!(e.memory_max_bytes, Some(1 << 30));
            }
            let unset = resolve(&Config::default(), mode, Applied::Pending).unwrap();
            assert_eq!(
                unset.queue.max_messages,
                QueueLimits::default().max_messages
            );
            assert_eq!(unset.store_max_bytes, None);
            assert_eq!(unset.memory_max_bytes, None);
        }
    }

    /// A zero watermark is refused as before: memory always, disk only where it runs.
    #[test]
    fn a_zero_watermark_is_refused_where_it_would_run() {
        let mut cfg = Config::default();
        cfg.limits.memory_max_bytes = Some(0);
        assert!(resolve(&cfg, StoreMode::Memory, Applied::Pending).is_err());
        let mut cfg = Config::default();
        cfg.durable.store_max_bytes = Some(0);
        assert!(
            resolve(&cfg, StoreMode::Durable, Applied::Pending).is_ok(),
            "no data directory, no disk watermark: a zero boots, as before"
        );
        cfg.node.data_dir = Some("/tmp/x".into());
        assert!(resolve(&cfg, StoreMode::Durable, Applied::Pending).is_err());
    }

    /// The maintainer's 2026-12-14 decision: read-back or drop-oldest is a choice, and
    /// each store arm has its own default (read-back where the log is on disk or
    /// replicated, drop-oldest where it is RAM).
    #[test]
    fn backlog_overflow_defaults_per_store_arm_and_an_explicit_value_wins() {
        let mut cfg = Config::default();
        assert!(
            backlog_read_back(&cfg, true),
            "durable and data-directory default"
        );
        assert!(!backlog_read_back(&cfg, false), "in-memory default");
        cfg.limits.backlog_overflow = Some("read-back".to_string());
        assert!(backlog_read_back(&cfg, false));
        cfg.limits.backlog_overflow = Some("drop-oldest".to_string());
        assert!(!backlog_read_back(&cfg, true));
    }

    #[test]
    fn queue_limits_read_overflow_policy_from_config() {
        let mut cfg = Config::default();
        cfg.limits.max_queued_messages = Some(42);
        cfg.limits.queue_overflow = Some("reject-newest".to_string());
        let q = queue_limits(&cfg).unwrap();
        assert_eq!(q.max_messages, 42);
        assert_eq!(q.overflow, OverflowPolicy::RejectNewest);
    }

    /// Issue #241: every one of the four knobs must reach the hub. A knob that is
    /// documented and inert is worse than an absent one — the operator's arithmetic would
    /// be wrong and nothing would say so.
    #[test]
    fn subscriber_limits_from_config_maps_every_knob() {
        // Unset config = today's behaviour, exactly.
        let cfg = Config::default();
        assert_eq!(
            subscriber_limits(&cfg).unwrap(),
            SubscriberLimits::default(),
            "an unset config must produce the pre-#241 bounds"
        );

        let mut cfg = Config::default();
        cfg.limits.max_backlog_messages = Some(4242);
        cfg.limits.max_backlog_bytes = Some(64 * 1024 * 1024);
        cfg.limits.max_outbound_bytes = Some(32 * 1024 * 1024);
        cfg.limits.max_inflight_messages = Some(77);
        let l = subscriber_limits(&cfg).unwrap();
        assert_eq!(l.max_backlog_messages, 4242);
        assert_eq!(l.max_backlog_bytes, Some(64 * 1024 * 1024));
        assert_eq!(l.max_outbound_bytes, Some(32 * 1024 * 1024));
        assert_eq!(l.max_inflight_messages, Some(77));
        // The resolver hands every arm the same bounds.
        assert_eq!(
            resolve(&cfg, StoreMode::Memory, Applied::Pending)
                .unwrap()
                .subscriber,
            l
        );

        // A value past usize is a startup error, not a silent truncation (32-bit path).
        let mut cfg = Config::default();
        cfg.limits.max_backlog_bytes = Some(u64::MAX);
        assert_eq!(
            subscriber_limits(&cfg).is_err(),
            usize::try_from(u64::MAX).is_err()
        );
        assert_eq!(precheck(&cfg).is_err(), usize::try_from(u64::MAX).is_err());
        assert!(precheck(&Config::default()).is_ok());
    }
}
