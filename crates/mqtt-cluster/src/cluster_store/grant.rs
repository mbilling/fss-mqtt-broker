//! What a lease source hands the store for a group this node holds (ADR 0094 D2
//! rule 1): the lease's epoch, and when the lease state holds agreed replica sets,
//! the group's set and the chain of its earlier sets, by node name.
//!
//! The lease state knows nodes by the ids the lease group uses, with a name beside
//! each. The store knows them by name. The id of a node is the hash of its name, and
//! the lease state does not check a pair it is given: this is where a stored name is
//! taken for a node only if it hashes to the id it is stored under.

use crate::lease::Epoch;
use crate::lease_raft::{Counted, LeaseView, RaftNodeId, ReplicationRecord};
use crate::NodeId;
use mqtt_storage::repl::ReplError;
use std::sync::Arc;

/// A group's lease as the store takes it from its [`LeaseSource`](super::LeaseSource).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseGrant {
    /// The epoch this node holds the group at.
    pub epoch: Epoch,
    /// The replication record of the same lease state; `None` from a source that has
    /// none, and the placement's adopted factor then applies.
    pub replication: Option<ReplicationRecord>,
    /// The group's agreed set and chain: when the lease state holds agreed sets.
    /// `None` is a lease whose set the holder forms from gossip, as before ADR 0094.
    pub agreed: Option<Arc<AgreedGrant>>,
}

/// The replica set a group's present epoch counts over, and the earlier sets whose
/// acknowledged writes are not yet shown to be carried forward.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgreedGrant {
    /// The present set, holder first. Every member has a name.
    pub set: Vec<NodeId>,
    /// The chain, oldest first.
    pub chain: Vec<ChainSet>,
}

/// One entry of a group's chain, by node name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChainSet {
    /// The entry's epoch.
    pub epoch: Epoch,
    /// Its set, holder first. `None` is a member the lease state has no usable name
    /// for: it stands for a node that never answers.
    pub set: Vec<Option<NodeId>>,
    /// How the epoch counted its acknowledgements.
    pub counted: Counted,
}

/// The grant `view` gives the node whose lease-group id is `local`.
///
/// # Errors
/// [`ReplError::NotOwner`] when the group has no lease or another node holds it.
/// [`ReplError::NoQuorum`] when the state is armed and the group's present set
/// cannot be named: a set with a member this node cannot address is not one it can
/// count over.
pub fn grant_from_view(view: &LeaseView, local: RaftNodeId) -> Result<LeaseGrant, ReplError> {
    let Some(lease) = view.lease.filter(|lease| lease.holder == local) else {
        return Err(ReplError::NotOwner);
    };
    let replication = Some(view.replication);
    if view.armed_at.is_none() {
        return Ok(LeaseGrant {
            epoch: lease.epoch,
            replication,
            agreed: None,
        });
    }
    let Some(agreed) = &view.agreed else {
        return Err(ReplError::NoQuorum);
    };
    let named = |id: &RaftNodeId| -> Option<NodeId> {
        crate::node_registry::named(*id, agreed.names.get(id)?)
    };
    let Some(set) = agreed.set.iter().map(named).collect::<Option<Vec<_>>>() else {
        return Err(ReplError::NoQuorum);
    };
    let chain = agreed
        .chain
        .iter()
        .map(|link| ChainSet {
            epoch: link.epoch,
            set: link.set.iter().map(named).collect(),
            counted: link.counted,
        })
        .collect();
    Ok(LeaseGrant {
        epoch: lease.epoch,
        replication,
        agreed: Some(Arc::new(AgreedGrant { set, chain })),
    })
}

/// The chain the holder of the group's next epoch would be granted: `view`'s chain,
/// and after it the present epoch over its set, which a set change puts on the chain
/// as an epoch counted over its agreed set. A member the lease state has no usable
/// name for is `None`, in the present set too: it stands for a node that never
/// answers. Empty for a group without an agreed set.
#[must_use]
pub fn chain_after(view: &LeaseView) -> Vec<ChainSet> {
    let (Some(lease), Some(agreed)) = (view.lease, &view.agreed) else {
        return Vec::new();
    };
    let named = |id: &RaftNodeId| -> Option<NodeId> {
        crate::node_registry::named(*id, agreed.names.get(id)?)
    };
    let link = |epoch: Epoch, set: &[RaftNodeId], counted: Counted| ChainSet {
        epoch,
        set: set.iter().map(named).collect(),
        counted,
    };
    let mut chain: Vec<ChainSet> = (agreed.chain.iter())
        .map(|earlier| link(earlier.epoch, &earlier.set, earlier.counted))
        .collect();
    chain.push(link(lease.epoch, &agreed.set, Counted::Agreed));
    chain
}

#[cfg(test)]
mod tests {
    use super::{grant_from_view, AgreedGrant, ChainSet, LeaseGrant};
    use crate::lease_raft::{
        AgreedLease, ChainLink, Counted, LeaseRecord, LeaseView, RaftNodeId, ReplicationRecord,
    };
    use crate::node_registry::raft_id;
    use crate::NodeId;
    use mqtt_storage::repl::ReplError;
    use std::collections::BTreeMap;

    fn node(name: &str) -> NodeId {
        NodeId(name.to_owned())
    }

    fn id(name: &str) -> RaftNodeId {
        raft_id(&node(name))
    }

    /// An armed view of a group that `a` holds at epoch 9 over [a, b], with two
    /// entries on its chain: one from before the arming over [a, b], one agreed
    /// over [a, c].
    fn armed_view() -> LeaseView {
        let names = ["a", "b", "c"].map(|name| (id(name), name.to_owned()));
        LeaseView {
            lease: Some(LeaseRecord {
                holder: id("a"),
                epoch: 9,
            }),
            replication: ReplicationRecord::default(),
            armed_at: Some(4),
            agreed: Some(AgreedLease {
                set: vec![id("a"), id("b")],
                tenure: 3,
                chain: vec![
                    ChainLink {
                        epoch: 3,
                        set: vec![id("a"), id("b")],
                        counted: Counted::Legacy,
                    },
                    ChainLink {
                        epoch: 7,
                        set: vec![id("a"), id("c")],
                        counted: Counted::Agreed,
                    },
                ],
                names: BTreeMap::from(names),
            }),
        }
    }

    fn agreed_of(view: &LeaseView) -> &AgreedLease {
        view.agreed.as_ref().expect("an armed view")
    }

    /// A lease state that is not armed grants what the lease source gave before
    /// agreed sets: the epoch and the record, and no set.
    #[test]
    fn an_unarmed_view_grants_the_epoch_and_the_record() {
        let mut view = armed_view();
        view.armed_at = None;
        view.agreed = None;
        view.replication.replicas = Some(2);
        let granted = grant_from_view(&view, id("a")).unwrap();
        let record = view.replication;
        assert_eq!(
            granted,
            LeaseGrant {
                epoch: 9,
                replication: Some(record),
                agreed: None
            }
        );
    }

    /// A group another node holds, or nobody, is not this node's, armed or not.
    #[test]
    fn another_holders_lease_is_not_owner() {
        let mut view = armed_view();
        assert!(matches!(
            grant_from_view(&view, id("b")),
            Err(ReplError::NotOwner)
        ));
        view.lease = None;
        assert!(matches!(
            grant_from_view(&view, id("a")),
            Err(ReplError::NotOwner)
        ));
        view.armed_at = None;
        view.agreed = None;
        assert!(matches!(
            grant_from_view(&view, id("a")),
            Err(ReplError::NotOwner)
        ));
    }

    /// An armed view grants the set and the chain by name, in the order the lease
    /// state holds them, each entry marked as the state marks it.
    #[test]
    fn an_armed_view_grants_the_set_and_the_chain_by_name() {
        let granted = grant_from_view(&armed_view(), id("a")).unwrap();
        assert_eq!(granted.epoch, 9);
        assert_eq!(
            granted.agreed.as_deref(),
            Some(&AgreedGrant {
                set: vec![node("a"), node("b")],
                chain: vec![
                    ChainSet {
                        epoch: 3,
                        set: vec![Some(node("a")), Some(node("b"))],
                        counted: Counted::Legacy,
                    },
                    ChainSet {
                        epoch: 7,
                        set: vec![Some(node("a")), Some(node("c"))],
                        counted: Counted::Agreed,
                    },
                ],
            })
        );
    }

    /// The lease state stores a name beside an id as it is given. A name that does
    /// not hash to the id it stands beside names nobody: in a chain it is a member
    /// that cannot answer, and in the present set it makes the set unusable.
    #[test]
    fn a_name_that_does_not_hash_to_its_id_names_nobody() {
        let mut view = armed_view();
        let names = &mut view.agreed.as_mut().unwrap().names;
        names.insert(id("c"), "not-c".to_owned());
        let granted = grant_from_view(&view, id("a")).unwrap();
        let chain = &granted.agreed.as_ref().unwrap().chain;
        assert_eq!(chain[1].set, [Some(node("a")), None]);
        assert_eq!(chain[0].set, [Some(node("a")), Some(node("b"))]);

        let names = &mut view.agreed.as_mut().unwrap().names;
        names.insert(id("b"), "not-b".to_owned());
        assert!(matches!(
            grant_from_view(&view, id("a")),
            Err(ReplError::NoQuorum)
        ));
    }

    /// A member the state holds no name for is the same: one that cannot answer in a
    /// chain, and no set to count over in the present one.
    #[test]
    fn a_member_without_a_name_cannot_answer_and_cannot_be_counted_over() {
        let mut view = armed_view();
        view.agreed.as_mut().unwrap().names.remove(&id("c"));
        let granted = grant_from_view(&view, id("a")).unwrap();
        assert_eq!(granted.agreed.as_ref().unwrap().chain[1].set[1], None);

        view.agreed.as_mut().unwrap().names.remove(&id("b"));
        assert!(matches!(
            grant_from_view(&view, id("a")),
            Err(ReplError::NoQuorum)
        ));
        assert_eq!(agreed_of(&view).set.len(), 2);
    }

    /// An armed state always holds a set for a leased group. A view without one is
    /// not a lease to count anything over.
    #[test]
    fn an_armed_view_without_a_set_is_no_quorum() {
        let mut view = armed_view();
        view.agreed = None;
        assert!(matches!(
            grant_from_view(&view, id("a")),
            Err(ReplError::NoQuorum)
        ));
    }
}
