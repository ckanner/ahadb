//! Resolve a bounded, independently selected prefix. The bucket is never a
//! source of parent links, permissions, member identities, or newer cuts.
use super::*;
use ahadb_archive::Reference;

pub(super) fn endpoint(chain: &[Pair]) -> Result<Pair> {
    if !(1..=MAX_WINDOWS).contains(&chain.len()) || chain[0].plan.depth() != 0 {
        return Err(Error::Dependency);
    }
    let mut prior = chain[0];
    for pair in &chain[1..] {
        if pair.plan.depth() == 0 || !pair.follows(prior) {
            return Err(Error::Dependency);
        }
        prior = *pair;
    }
    Ok(prior)
}

/// Restore only an explicitly authorized segment, including all intermediate
/// states. The returned sandbox is detached and confers no client access.
pub fn recover_chain<M: Machine>(
    chain: &[Pair],
    reader: &mut dyn Get,
    mut fresh: impl FnMut(Plan) -> Result<M>,
) -> Result<Recovered<M>> {
    Ok(assemble(chain, reader, &mut fresh)?.0)
}

/// Keep immutable references, not a second copy of every snapshot. The
/// maximum number of constituent windows is checked by the chain builder.
#[derive(Default)]
pub(super) struct Inventory(Vec<Vec<Reference>>);
impl Inventory {
    pub fn append(&mut self, proof: &Verified) {
        self.0.truncate(usize::from(proof.window().depth()));
        let pages = proof
            .references()
            .iter()
            .map(|r| Reference {
                key: r.key.clone(),
                bytes: r.bytes,
            })
            .collect();
        self.0.push(pages);
    }
    pub fn audit(&self, plan: Plan, reader: &mut dyn Get) -> ahadb_archive::Result<()> {
        for window in self
            .0
            .get(..usize::from(plan.depth()))
            .ok_or(ahadb_archive::Error::Source)?
        {
            for (i, r) in window.iter().enumerate() {
                transfer::fetch(plan.window.stream(), i, r, reader)?;
            }
        }
        Ok(())
    }
}

pub(super) fn assemble<M: Machine>(
    chain: &[Pair],
    reader: &mut dyn Get,
    fresh: &mut dyn FnMut(Plan) -> Result<M>,
) -> Result<(Recovered<M>, Inventory)> {
    endpoint(chain)?;
    let mut prior = chain[0];
    let mut result = prior.reopen(reader, fresh(prior.plan)?, None)?;
    let mut inventory = Inventory::default();
    inventory.append(&result.proof);
    for pair in &chain[1..] {
        let state = result.state;
        drop(result.machine);
        let parent = Inherited {
            pin: prior.digest(),
            image: &state,
        };
        result = pair.reopen(reader, fresh(pair.plan)?, Some(parent))?;
        inventory.append(&result.proof);
        prior = *pair;
    }
    Ok((result, inventory))
}
