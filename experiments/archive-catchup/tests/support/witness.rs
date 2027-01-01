//! Parent-to-child test fixture only. A separate supervisor digest binds the
//! trusted seed, actual voter statements, pins and exact live oracle replies.
//! None are inferred from the files provided by the object store.
use super::*;
use cluster::voters;

pub struct Witness {
    pub seed: Seed,
    pub expected: Digest,
    pub first: [Proof; 3],
    pub last: [Proof; 3],
    pub marker: [u8; MARKER_BYTES],
    pub commitment: Digest,
    pub receipts: [Receipt; 4],
}

fn take<const N: usize>(input: &mut &[u8]) -> [u8; N] {
    let (first, rest) = input.split_first_chunk::<N>().unwrap();
    *input = rest;
    *first
}
fn body(input: &mut &[u8]) -> Box<[u8]> {
    let size = u32::from_be_bytes(take(input)) as usize;
    let (data, rest) = input.split_at(size);
    *input = rest;
    data.into()
}
fn voters_at_cut(input: &mut &[u8], group: Group) -> [Proof; 3] {
    voters().map(|identity| {
        let claim = Statement {
            group,
            identity,
            index: u64::from_be_bytes(take(input)),
            term: u64::from_be_bytes(take(input)),
            digest: take(input),
            state: take(input),
        };
        Proof::authenticated(identity, claim).unwrap()
    })
}
impl Witness {
    pub fn bytes(&self) -> Vec<u8> {
        let origin = self.seed.baseline();
        let mut bytes = self.expected.to_vec();
        bytes.extend(origin.scope);
        bytes.extend(origin.tasks.to_be_bytes());
        bytes.extend((origin.image.len() as u32).to_be_bytes());
        bytes.extend_from_slice(&origin.image);
        for set in [self.first, self.last] {
            for (actual, member) in set.iter().zip(voters()) {
                let s = actual.statement();
                assert_eq!(s.identity, member);
                assert_eq!(s.group, self.seed.group());
                bytes.extend(s.index.to_be_bytes());
                bytes.extend(s.term.to_be_bytes());
                bytes.extend(s.digest);
                bytes.extend(s.state);
            }
        }
        bytes.extend(self.marker);
        bytes.extend(self.commitment);
        for reply in &self.receipts {
            bytes.extend(reply.cut.to_be_bytes());
            bytes.extend(reply.ordinal.to_be_bytes());
            bytes.extend((reply.result.len() as u32).to_be_bytes());
            bytes.extend_from_slice(&reply.result);
        }
        bytes
    }
    pub fn from_supervisor(mut bytes: &[u8], trusted: &str) -> Self {
        assert_eq!(hex(image_digest(bytes)), trusted);
        let expected = take(&mut bytes);
        let baseline = Baseline {
            scope: take(&mut bytes),
            tasks: u16::from_be_bytes(take(&mut bytes)),
            image: body(&mut bytes),
        };
        let seed = seed(Some(baseline));
        assert_eq!(seed.digest(), expected);
        let first = voters_at_cut(&mut bytes, seed.group());
        let last = voters_at_cut(&mut bytes, seed.group());
        let marker = take(&mut bytes);
        let commitment = take(&mut bytes);
        let receipts = std::array::from_fn(|_| Receipt {
            cut: u64::from_be_bytes(take(&mut bytes)),
            ordinal: u32::from_be_bytes(take(&mut bytes)),
            result: body(&mut bytes),
        });
        assert!(bytes.is_empty());
        Self {
            seed,
            expected,
            first,
            last,
            marker,
            commitment,
            receipts,
        }
    }
}
