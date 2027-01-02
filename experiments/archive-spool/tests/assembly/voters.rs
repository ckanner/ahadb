//! Independently read each real voter's compacted image and committed suffix.
use crate::support::{cluster::voters, event, id, lookup};
use ahadb_consensus::{Certificate, Entry};
use ahadb_transaction::{
    Answer, Control, Head, Node, Open, Output, Proof, Query, Receipt, Recovery, Reject, Seed,
    Ticket,
};
use std::{collections::VecDeque, path::Path};

pub struct Live(Vec<Node>);
impl Live {
    pub fn create(dir: &Path, expected: &Seed) -> Self {
        let nodes = voters()
            .into_iter()
            .enumerate()
            .map(|(i, member)| {
                Node::open(
                    &dir.join(i.to_string()),
                    member,
                    member.node,
                    expected.clone(),
                    expected.digest(),
                    Open::Create,
                )
                .unwrap()
            })
            .collect();
        Self::elect(nodes)
    }

    pub fn lose_third(self, dir: &Path, expected: &Seed, proofs: &[Proof; 3]) -> Self {
        let tips: [_; 2] = std::array::from_fn(|i| self.0[i].status().unwrap().progress);
        drop(self);
        // The quorum must recover without consulting either archive spool.
        let nodes = tips
            .into_iter()
            .enumerate()
            .map(|(i, tip)| {
                let node = Node::recover_at(
                    &dir.join(i.to_string()),
                    voters()[i],
                    id(1070 + i as u128),
                    expected.clone(),
                    expected.digest(),
                    tip,
                    Recovery::Compacted(proofs),
                )
                .unwrap();
                assert_eq!(node.status().unwrap().progress, tip);
                node
            })
            .collect();
        Self::elect(nodes)
    }

    fn elect(nodes: Vec<Node>) -> Self {
        let mut live = Self(nodes);
        let campaign = live.0[0].campaign().unwrap();
        assert!(live.drive(campaign).is_none());
        assert!(live.0[0].status().unwrap().ready);
        live
    }

    fn drive(&mut self, out: Output) -> Option<Result<Answer, Reject>> {
        let mut packets = VecDeque::from(out.packets);
        let mut answer = out.answer;
        let mut budget = 1024u32;
        while let Some(envelope) = packets.pop_front() {
            budget = budget.checked_sub(1).expect("nonconverging election");
            let msg = &envelope.packet.message;
            if msg.to == 3 && self.0.len() == 2 {
                continue;
            }
            let next = self.0[msg.to as usize - 1]
                .receive(msg.from, envelope)
                .unwrap();
            packets.extend(next.packets);
            if let Some(reply) = next.answer {
                assert!(answer.replace(reply).is_none());
            }
        }
        answer.map(|(id, reply)| {
            assert_eq!(Some(id), out.read);
            reply
        })
    }
    fn decide(&mut self, out: Output) -> Ticket {
        let ticket = out.admission.unwrap();
        assert!(self.drive(out).is_none());
        for member in &self.0 {
            let status = member.status().unwrap();
            assert!(status.progress.commit >= ticket.index && status.applied >= ticket.index);
        }
        ticket
    }

    fn query(&mut self, q: Query) -> Result<Answer, Reject> {
        let read = self.0[0].read(q).unwrap();
        self.drive(read).unwrap()
    }

    pub fn head(&mut self) -> Head {
        let Answer::View { head, active: true } = self.query(Query::Inspect).unwrap() else {
            panic!("inactive head")
        };
        head
    }

    pub fn lookup(&mut self, n: u16) -> Result<Answer, Reject> {
        let key = lookup(n);
        self.query(Query::Lookup {
            scope: key.scope,
            subject: key.subject,
            request: key.request,
        })
    }

    pub fn receipt(&mut self, n: u16) -> Receipt {
        let Answer::Committed(result) = self.lookup(n).unwrap() else {
            panic!("lost receipt {n}")
        };
        result
    }

    pub(super) fn cas(&mut self, before: Head, input: ahadb_transaction::Write) -> (Head, Receipt) {
        let proposed = self.0[0].write(before, &[input]).unwrap();
        let ticket = self.decide(proposed);
        let Answer::Applied(Ok(next)) = self.query(Query::Outcome(ticket)).unwrap() else {
            panic!("slot {} did not commit", ticket.index)
        };
        assert_eq!(next.cut, before.cut + 1);
        let Answer::Committed(result) = self
            .query(Query::Lookup {
                scope: before.authority.scope,
                subject: input.request.key.subject,
                request: input.request,
            })
            .unwrap()
        else {
            panic!("slot {} lost its receipt", ticket.index)
        };
        assert_eq!((result.cut, result.ordinal), (next.cut, 0));
        assert_eq!(result.result.len(), 15);
        assert_eq!(result.result[0], 1);
        assert_eq!(result.result[1..3], input.claim.task.to_be_bytes());
        assert_eq!(
            result.result[3..7],
            (input.claim.expected + 1).to_be_bytes()
        );
        (next, result)
    }

    pub fn append(&mut self, ns: &[u16]) {
        let writes: Vec<_> = ns.iter().copied().map(event).collect();
        let before = self.head();
        let proposed = self.0[0].write_events(before, &writes).unwrap();
        self.decide(proposed);
        assert_eq!(self.head().cut, before.cut + 1);
        for (ordinal, n) in ns.iter().enumerate() {
            let got = self.receipt(*n);
            assert_eq!(got.cut, before.cut + 1);
            assert_eq!(got.ordinal, ordinal as u32);
        }
    }

    pub fn revoke(&mut self) {
        let before = self.head();
        let proposed = self.0[0].control(before, Control::Revoke(id(91))).unwrap();
        self.decide(proposed);
        assert_eq!(self.lookup(2), Err(Reject::Denied));
    }

    pub fn certify(&mut self) -> [Proof; 3] {
        let votes = std::array::from_fn(|i| self.0[i].prove().unwrap());
        Certificate::new(voters(), &votes).unwrap();
        votes
    }

    pub fn compact(&mut self, proofs: &[Proof; 3]) {
        for node in &mut self.0 {
            node.compact(proofs).unwrap();
        }
    }

    pub fn copy(
        &mut self,
        i: usize,
        base: &Certificate,
        tip: &Certificate,
    ) -> (Vec<u8>, Vec<Entry>) {
        let node = &mut self.0[i];
        let image = node.export_snapshot(base).unwrap();
        let tail = (base.index() + 1..=tip.index())
            .map(|at| node.committed_entry(at).unwrap())
            .collect();
        (image, tail)
    }
}
