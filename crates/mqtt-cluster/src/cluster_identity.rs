//! Cluster identity ([ADR 0054](../../../docs/adr/0054-operator-facing-state-surface.md) T2).
//!
//! Before this module, nothing distinguished two separately-founded clusters: the
//! seedless-founder rule was the *sole* split-brain guard, with no post-hoc
//! detector — a founder restarted over a lost data dir would happily found a
//! second cluster beside the survivors, and only a key/CA mismatch would stop the
//! two mixing. The identity closes that: the **founder mints** a random id at
//! first bootstrap, every datagram carries it, **joiners adopt** it on first
//! authenticated contact, and the SWIM driver **drops** (and counts) gossip from
//! a foreign cluster — detection *and* containment.
//!
//! Persistence is a plain file (`cluster-id` under the data dir), deliberately
//! not a store schema change: it works identically for durable and in-memory
//! nodes (the latter simply hold the id in memory and re-learn it on restart).
//!
//! The id also carries which release's default limits the cluster runs (ADR 0041,
//! 0041-T21a): a founder may mint it with a suffix ([`load_or_mint_with`]), and
//! every joiner adopts the whole string. Nothing here reads the suffix; the id
//! stays an opaque string on the wire, on disk and in every comparison, which is
//! what lets a 1.3.0 node adopt and keep a suffixed id.
//!
//! [`load_or_mint_with`]: ClusterIdentity::load_or_mint_with

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::RwLock;

/// The id's byte length before hex encoding (128 bits — collision-proof for any
/// plausible number of accidental foundings).
const ID_BYTES: usize = 16;

/// This node's view of the cluster identity. Shared (`Arc`) between the SWIM
/// driver (stamp + guard), the `/statusz` body, and the metrics wiring.
#[derive(Debug)]
pub struct ClusterIdentity {
    id: RwLock<Option<String>>,
    /// Whether this node is the founder (started seedless).
    founder: bool,
    /// Whether THIS process minted a fresh id at startup — a founding event.
    /// A founding on anything but a brand-new cluster's first boot is the
    /// split-brain alarm (`foundings_total` in the metrics).
    minted: AtomicBool,
    /// Where the id persists (`<data_dir>/cluster-id`); `None` = in-memory only.
    path: Option<PathBuf>,
}

impl ClusterIdentity {
    /// Load the persisted id, or — on a founder with none persisted — mint one.
    /// A joiner with nothing persisted starts unknown and adopts on first
    /// authenticated contact ([`adopt`](Self::adopt)).
    ///
    /// # Errors
    /// I/O errors reading or writing the id file.
    pub fn load_or_mint(founder: bool, path: Option<PathBuf>) -> std::io::Result<Self> {
        Self::load_or_mint_with(founder, path, "")
    }

    /// [`load_or_mint`](Self::load_or_mint), with `mint_suffix` appended to an id
    /// this call mints. A loaded id is never changed, whatever the suffix: the
    /// split-brain guard compares ids as strings, so rewriting one would cut the
    /// node off from its cluster. A minted id is written durably (file and
    /// directory synced) before this returns.
    ///
    /// # Errors
    /// I/O errors reading or writing the id file.
    pub fn load_or_mint_with(
        founder: bool,
        path: Option<PathBuf>,
        mint_suffix: &str,
    ) -> std::io::Result<Self> {
        let persisted = match &path {
            Some(p) if p.exists() => {
                let raw = std::fs::read_to_string(p).map_err(|e| {
                    std::io::Error::new(
                        e.kind(),
                        format!("read cluster identity {}: {e}", p.display()),
                    )
                })?;
                let id = raw.trim().to_string();
                if id.is_empty() {
                    None
                } else {
                    Some(id)
                }
            }
            _ => None,
        };
        let identity = Self {
            id: RwLock::new(persisted.clone()),
            founder,
            minted: AtomicBool::new(false),
            path,
        };
        if persisted.is_none() && founder {
            let minted = format!("{}{mint_suffix}", mint());
            identity.persist(&minted, true)?;
            *identity
                .id
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(minted);
            identity.minted.store(true, Ordering::Release);
        }
        Ok(identity)
    }

    /// The cluster id, once known.
    #[must_use]
    pub fn get(&self) -> Option<String> {
        self.id
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Whether this node founded the cluster (started seedless).
    #[must_use]
    pub fn founder(&self) -> bool {
        self.founder
    }

    /// Whether this process minted a fresh id at startup (a founding event).
    #[must_use]
    pub fn minted(&self) -> bool {
        self.minted.load(Ordering::Acquire)
    }

    /// Adopt `id` as the cluster identity if none is known yet (a joiner's first
    /// authenticated contact). Returns whether the adoption happened; an already
    /// known identity is never overwritten (a differing one is the caller's
    /// `cluster-mismatch` rejection, not an adoption).
    pub fn adopt(&self, id: &str) -> bool {
        let mut guard = self
            .id
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.is_some() {
            return false;
        }
        *guard = Some(id.to_string());
        drop(guard);
        // Best-effort persistence: a failed write means re-adoption on restart,
        // never a wrong identity. Not synced: this runs inside the gossip receive
        // path, and a lost write only costs a second adoption.
        let _ = self.persist(id, false);
        true
    }

    /// Write the id to a temporary file and rename it over `cluster-id`, so the file
    /// is never seen half-written. `durable` also syncs the file before the rename
    /// and the directory after it: a founder's id must reach the disk before the
    /// data dir's `node-id` stamp does, or a power loss could leave a stamped
    /// directory with no id, which would then be re-minted without its suffix.
    ///
    /// Errors name the FILE. The founder path is reached during startup and propagates
    /// straight out of `main`, so a bare `NotFound` here used to surface as
    /// `Error: Os { code: 2, kind: NotFound }` with no path and no clue that the cause was a
    /// data directory the operator had not created yet.
    fn persist(&self, id: &str, durable: bool) -> std::io::Result<()> {
        let Some(p) = &self.path else {
            return Ok(());
        };
        let named = |e: std::io::Error| {
            std::io::Error::new(
                e.kind(),
                format!("write cluster identity {}: {e}", p.display()),
            )
        };
        let tmp = p.with_extension("tmp");
        let written = (|| {
            use std::io::Write;
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(format!("{id}\n").as_bytes())?;
            if durable {
                f.sync_all()?;
            }
            drop(f);
            std::fs::rename(&tmp, p)
        })();
        if let Err(e) = written {
            let _ = std::fs::remove_file(&tmp);
            return Err(named(e));
        }
        #[cfg(unix)]
        if durable {
            if let Some(dir) = p.parent().filter(|d| !d.as_os_str().is_empty()) {
                std::fs::File::open(dir)
                    .and_then(|d| d.sync_all())
                    .map_err(named)?;
            }
        }
        Ok(())
    }
}

/// Mint a fresh random id (hex).
fn mint() -> String {
    let mut bytes = [0u8; ID_BYTES];
    aws_lc_rs::rand::fill(&mut bytes).expect("system RNG");
    bytes.iter().fold(String::new(), |mut s, b| {
        use std::fmt::Write;
        let _ = write!(s, "{b:02x}");
        s
    })
}

#[cfg(test)]
mod tests {
    use super::ClusterIdentity;

    fn temp_path(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("mqttd-cid-{}-{tag}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("cluster-id")
    }

    /// A founder mints once and reloads the SAME id — a restart is not a founding.
    #[test]
    fn a_founder_mints_once_and_reloads_stably() {
        let path = temp_path("founder");
        let first = ClusterIdentity::load_or_mint(true, Some(path.clone())).unwrap();
        let id = first.get().expect("founder mints");
        assert_eq!(id.len(), 32, "16 bytes hex");
        assert!(first.minted(), "first boot is a founding event");

        let reloaded = ClusterIdentity::load_or_mint(true, Some(path.clone())).unwrap();
        assert_eq!(reloaded.get().as_deref(), Some(id.as_str()));
        assert!(!reloaded.minted(), "a reload is NOT a founding");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    /// A joiner starts unknown, adopts on first contact, persists the adoption,
    /// and never overwrites a known identity.
    #[test]
    fn a_joiner_adopts_once_and_persists() {
        let path = temp_path("joiner");
        let joiner = ClusterIdentity::load_or_mint(false, Some(path.clone())).unwrap();
        assert_eq!(joiner.get(), None, "a joiner does not mint");
        assert!(!joiner.minted());

        assert!(joiner.adopt("aaaa"));
        assert_eq!(joiner.get().as_deref(), Some("aaaa"));
        assert!(
            !joiner.adopt("bbbb"),
            "a known identity is never overwritten"
        );
        assert_eq!(joiner.get().as_deref(), Some("aaaa"));

        let reloaded = ClusterIdentity::load_or_mint(false, Some(path.clone())).unwrap();
        assert_eq!(
            reloaded.get().as_deref(),
            Some("aaaa"),
            "adoption persisted"
        );
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    /// A founder mints with the suffix it is given, reloads the same id, and never
    /// changes an id it loaded, whatever suffix a later boot asks for (0041-T21a).
    #[test]
    fn a_suffix_goes_on_a_minted_id_only() {
        let path = temp_path("suffix");
        let first = ClusterIdentity::load_or_mint_with(true, Some(path.clone()), "-1.4").unwrap();
        let id = first.get().expect("founder mints");
        assert!(id.ends_with("-1.4"), "{id}");
        assert_eq!(id.len(), 36, "32 hex characters and the suffix");
        assert!(first.minted());
        let on_disk = std::fs::read_to_string(&path).unwrap();
        assert_eq!(on_disk.trim(), id, "the suffixed id is what persists");

        let reloaded = ClusterIdentity::load_or_mint_with(true, Some(path.clone()), "").unwrap();
        assert_eq!(reloaded.get().as_deref(), Some(id.as_str()));
        assert!(!reloaded.minted());

        // An untagged id on disk stays untagged under a suffix.
        std::fs::write(&path, "0123456789abcdef0123456789abcdef\n").unwrap();
        let kept = ClusterIdentity::load_or_mint_with(true, Some(path.clone()), "-1.4").unwrap();
        assert_eq!(
            kept.get().as_deref(),
            Some("0123456789abcdef0123456789abcdef")
        );
        assert!(!kept.minted());
        // A joiner never mints, suffix or not, and adopts a suffixed id verbatim.
        let joiner_path = temp_path("suffix-joiner");
        let joiner =
            ClusterIdentity::load_or_mint_with(false, Some(joiner_path.clone()), "-1.4").unwrap();
        assert_eq!(joiner.get(), None);
        assert!(joiner.adopt(&id));
        assert_eq!(
            std::fs::read_to_string(&joiner_path).unwrap().trim(),
            id,
            "the adopted id persists whole"
        );
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
        let _ = std::fs::remove_dir_all(joiner_path.parent().unwrap());
    }

    /// A write that fails leaves no temporary file behind and names `cluster-id`, not
    /// the temporary file, in its error.
    #[test]
    fn a_failed_write_names_the_id_file_and_leaves_no_temporary() {
        let path = temp_path("blocked");
        let identity = ClusterIdentity::load_or_mint(false, Some(path.clone())).unwrap();
        // A non-empty directory where the file should be: the rename fails.
        std::fs::create_dir_all(path.join("occupied")).unwrap();
        let err = identity
            .persist("0123-1.4", true)
            .expect_err("the rename onto a non-empty directory fails");
        let msg = err.to_string();
        assert!(
            msg.contains(&format!("write cluster identity {}", path.display())),
            "{msg}"
        );
        assert!(
            !path.with_extension("tmp").exists(),
            "the temporary file is removed"
        );
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    /// Two founders mint DIFFERENT ids — the property split-brain detection rests on.
    #[test]
    fn two_foundings_yield_distinct_ids() {
        let a = ClusterIdentity::load_or_mint(true, None).unwrap();
        let b = ClusterIdentity::load_or_mint(true, None).unwrap();
        assert_ne!(a.get(), b.get());
    }
}
