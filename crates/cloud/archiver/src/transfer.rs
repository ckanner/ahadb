//! The client cannot replace an earlier stage with a later success. Reopen
//! the named source, check each page again while copying, then reopen the
//! exact remote graph in a separate machine before offering a completion.
use super::*;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

#[derive(Clone, Default)]
pub(super) struct Permit(Arc<AtomicBool>);
impl Permit {
    pub fn revoke(&self) {
        self.0.store(true, Ordering::Release)
    }
    pub fn active(&self) -> bool {
        !self.0.load(Ordering::Acquire)
    }
    fn check(&self) -> std::result::Result<(), Fault> {
        if self.active() {
            Ok(())
        } else {
            Err(Fault::Credentials)
        }
    }
}

pub(super) struct Input<'a> {
    reader: &'a mut dyn Get,
    permit: &'a Permit,
    gets: u32,
    requested: u64,
}
impl<'a> Input<'a> {
    pub fn new(reader: &'a mut dyn Get, permit: &'a Permit) -> Self {
        Self {
            reader,
            permit,
            gets: 0,
            requested: 0,
        }
    }
    pub(super) fn cost(&self) -> Cost {
        Cost {
            gets: self.gets,
            requested: self.requested,
            ..Cost::default()
        }
    }
}
impl Get for Input<'_> {
    fn get_exact(&mut self, key: &str, n: usize) -> std::result::Result<Vec<u8>, Fault> {
        self.permit.check()?;
        self.gets += 1;
        self.requested += n as u64;
        let result = self.reader.get_exact(key, n);
        self.permit.check()?;
        result
    }
}

pub(super) struct Output<'a> {
    writer: &'a mut dyn Create,
    permit: &'a Permit,
    cost: Cost,
}
impl<'a> Output<'a> {
    pub fn new(writer: &'a mut dyn Create, permit: &'a Permit) -> Self {
        Self {
            writer,
            permit,
            cost: Cost::default(),
        }
    }
    pub fn cost(&self, other: &Input<'_>) -> Cost {
        Cost {
            gets: other.gets,
            requested: other.requested,
            ..self.cost
        }
    }
}
impl Create for Output<'_> {
    fn create_if_absent(&mut self, key: &str, body: &[u8]) -> std::result::Result<Creation, Fault> {
        self.permit.check()?;
        let n = body.len() as u64;
        self.cost.puts += 1;
        self.cost.submitted += n;
        let status = self.writer.create_if_absent(key, body);
        match status {
            Ok(Creation::Created) => self.cost.created += n,
            Ok(Creation::Exists) => self.cost.reused += n,
            Err(Fault::Timeout) => self.cost.uncertain += n,
            _ => {}
        }
        self.permit.check()?;
        status
    }
}

pub(super) struct Checked {
    pub proof: Verified,
    pub local: Cost,
    pub remote: Cost,
}

/// The preceding terminal image never enters the foreground queue. The
/// controller must confirm publication before the next offer can be made.
#[derive(Default)]
pub(super) struct Cache {
    latest: Option<(Digest, Vec<u8>)>,
    inventory: segment::Inventory,
}
impl Cache {
    fn previous(&self, plan: Plan) -> Result<Option<Inherited<'_>>> {
        match (plan.window.predecessor(), &self.latest) {
            (None, _) => Ok(None),
            (Some(pin), Some((known, image))) if pin == *known => {
                Ok(Some(Inherited { pin, image }))
            }
            _ => Err(Error::Dependency),
        }
    }
}

pub(super) fn open(
    backend: &mut impl Backend,
    permit: &Permit,
    chain: &[Pair],
    cache: &mut Cache,
) -> Result<Checked> {
    let pair = segment::endpoint(chain)?;
    let mut remote = backend.reader(pair.plan)?;
    let mut reader = Input::new(&mut remote, permit);
    let (opened, inventory) =
        segment::assemble(chain, &mut reader, &mut |plan| backend.isolate(plan))?;
    cache.latest = Some((pair.digest(), opened.state));
    cache.inventory = inventory;
    Ok(Checked {
        proof: opened.proof,
        local: Cost::default(),
        remote: reader.cost(),
    })
}

pub(super) fn upload(
    backend: &mut impl Backend,
    permit: &Permit,
    pair: Pair,
    source: &mut dyn Get,
    cache: &mut Cache,
) -> Result<Checked> {
    let parent = cache.previous(pair.plan)?;
    let mut input = Input::new(source, permit);
    cache
        .inventory
        .audit(pair.plan, &mut input)
        .map_err(local)?;
    let held = pair
        .reopen(&mut input, backend.isolate(pair.plan)?, parent)
        .map_err(Error::Local)?
        .proof;
    let mut destination = backend.writer(pair.plan)?;
    let mut verify = backend.reader(pair.plan)?;
    let mut writer = Output::new(&mut destination, permit);
    let mut reader = Input::new(&mut verify, permit);
    // An authenticated in-memory seam is never proof the pinned remote
    // prefix still exists. Check its exact pages before creating a suffix.
    cache.inventory.audit(pair.plan, &mut reader)?;
    copy(&held, &mut input, &mut writer, &mut reader)?;
    let opened = pair.reopen(&mut reader, backend.isolate(pair.plan)?, parent)?;
    cache.latest = Some((pair.digest(), opened.state));
    cache.inventory.append(&opened.proof);
    Ok(Checked {
        proof: opened.proof,
        local: input.cost(),
        remote: writer.cost(&reader),
    })
}

pub(super) fn local(error: ahadb_archive::Error) -> Error {
    match error {
        ahadb_archive::Error::Corrupt => Error::Corrupt,
        _ => Error::Source,
    }
}

pub(super) fn fetch(
    stream: Stream,
    i: usize,
    reference: &ahadb_archive::Reference,
    reader: &mut dyn Get,
) -> ahadb_archive::Result<(ahadb_archive::Object, Vec<u8>)> {
    let kind = if i == 0 {
        ObjectKind::Manifest
    } else {
        ObjectKind::Payload
    };
    let n = reference.bytes;
    let body = reader
        .get_exact(&reference.key, n)
        .map_err(ahadb_archive::Error::Storage)?;
    if body.len() != n {
        return Err(ahadb_archive::Error::Source);
    }
    let digest = image_digest(&body);
    let address = || stream.object(kind, digest, n).expect("verified page width");
    if address().into_reference() != *reference {
        return Err(ahadb_archive::Error::Corrupt);
    }
    Ok((address(), body))
}

pub(super) fn copy(
    held: &Verified,
    source: &mut dyn Get,
    writer: &mut dyn Create,
    reader: &mut dyn Get,
) -> Result<()> {
    let stream = held.window().stream();
    // Position zero is the manifest. Never publish it before all payloads.
    for (i, reference) in held.references().iter().enumerate().rev() {
        let (address, body) = fetch(stream, i, reference, source).map_err(local)?;
        address.store(writer, reader, &body)?;
    }
    Ok(())
}
