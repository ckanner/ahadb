//! Three real voters and private local Raft Engine directories. The test
//! harness only forwards authenticated envelopes and compares public results.
use super::*;
use std::{collections::VecDeque, path::Path};

pub struct GroupTest {
    nodes: BTreeMap<u64, Node>,
}

pub fn voters() -> [Identity; 3] {
    [1, 2, 3].map(|n| Identity {
        deployment: authority().scope.deployment,
        node: id(n),
        volume_incarnation: id(900 + n),
    })
}

impl GroupTest {
    pub fn fresh(dir: &Path, seed: &Seed) -> Self {
        let nodes = voters().map(|node| {
            let who = node.node.get() as u64;
            let local = Node::open(
                &dir.join(who.to_string()),
                node,
                node.node,
                seed.clone(),
                seed.digest(),
                Open::Create,
            )
            .unwrap();
            (who, local)
        });
        Self::elect(nodes.into())
    }

    pub fn reboot_majority(self, dir: &Path, seed: &Seed, base: &[Proof; 3]) -> Self {
        let tips = voters().map(|v| {
            self.nodes[&(v.node.get() as u64)]
                .status()
                .unwrap()
                .progress
        });
        drop(self);
        let mut nodes = BTreeMap::new();
        for (i, &node) in voters()[..2].iter().enumerate() {
            let who = node.node.get() as u64;
            let live = Node::recover_at(
                &dir.join(who.to_string()),
                node,
                id(401 + i as u128),
                seed.clone(),
                seed.digest(),
                tips[i],
                Recovery::Compacted(base),
            )
            .unwrap();
            assert_eq!(live.status().unwrap().progress, tips[i]);
            nodes.insert(who, live);
        }
        Self::elect(nodes)
    }

    fn elect(nodes: BTreeMap<u64, Node>) -> Self {
        let mut voters = Self { nodes };
        let election = voters.leader().campaign().unwrap();
        assert!(voters.drive(election).is_none());
        assert!(voters.leader().status().unwrap().ready);
        voters
    }

    pub fn leader(&mut self) -> &mut Node {
        self.nodes.get_mut(&1).unwrap()
    }

    // Only voter 3 may be offline, and only after the two-volume restart.
    fn drive(&mut self, out: Output) -> Option<(ReadId, std::result::Result<Answer, Reject>)> {
        let mut queue = VecDeque::from(out.packets);
        let mut reply = out.answer;
        let mut routed = 0;
        while let Some(packet) = queue.pop_front() {
            routed += 1;
            assert!(routed <= 1024, "delivery did not converge");
            let from = packet.packet.message.from;
            let to = packet.packet.message.to;
            if to == 3 && self.nodes.len() == 2 {
                continue;
            }
            let next = self
                .nodes
                .get_mut(&to)
                .unwrap()
                .receive(from, packet)
                .unwrap();
            queue.extend(next.packets);
            if let Some(answer) = next.answer {
                assert!(reply.replace(answer).is_none());
            }
        }
        reply
    }

    pub fn decide(&mut self, out: Output) -> Ticket {
        let proposal = out.admission.unwrap();
        assert!(self.drive(out).is_none());
        for node in self.nodes.values() {
            let s = node.status().unwrap();
            assert!(s.progress.commit >= proposal.index && s.applied >= proposal.index);
        }
        proposal
    }

    pub fn query(&mut self, q: Query) -> std::result::Result<Answer, Reject> {
        let pending = self.leader().read(q).unwrap();
        let id = pending.read.unwrap();
        let (returned, answer) = self.drive(pending).unwrap();
        assert_eq!(returned, id);
        answer
    }

    pub fn head(&mut self) -> Head {
        match self.query(Query::Inspect).unwrap() {
            Answer::View { head, active: true } => head,
            other => panic!("unexpected view {other:?}"),
        }
    }

    pub fn lookup(&mut self, request: Lookup) -> std::result::Result<Answer, Reject> {
        self.query(Query::Lookup {
            scope: request.scope,
            subject: request.subject,
            request: request.request,
        })
    }

    pub fn receipt(&mut self, n: u16) -> Receipt {
        match self.lookup(lookup(n)).unwrap() {
            Answer::Committed(r) => r,
            other => panic!("no exact receipt {other:?}"),
        }
    }

    pub fn certify(&mut self) -> [Proof; 3] {
        let proofs = [1, 2, 3].map(|who| self.nodes.get_mut(&who).unwrap().prove().unwrap());
        Certificate::new(voters(), &proofs).unwrap();
        proofs
    }

    pub fn compact(&mut self, proofs: &[Proof; 3]) {
        for voter in self.nodes.values_mut() {
            voter.compact(proofs).unwrap();
        }
    }

    pub fn export(&mut self, base: &Certificate, tip: &Certificate) -> (Vec<u8>, Vec<Entry>) {
        assert!(self.leader().committed_entry(base.index()).is_err());
        assert!(self.leader().committed_entry(tip.index() + 1).is_err());
        assert!(self.leader().export_snapshot(tip).is_err());
        let copy = |node: &mut Node| {
            let image = node.export_snapshot(base).unwrap();
            let tail = (base.index() + 1..=tip.index())
                .map(|i| node.committed_entry(i).unwrap())
                .collect::<Vec<_>>();
            (image, tail)
        };
        let first = copy(self.leader());
        for who in [2, 3] {
            assert!(first == copy(self.nodes.get_mut(&who).unwrap()));
        }
        first
    }
}
