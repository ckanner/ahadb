//! Cursor tokens bind one retained prefix to a reader, project and policy.
//! The trusted transport must authenticate public tokens. A digest by itself
//! cannot grant permission or prove a consumer has processed earlier events.
use super::*;

pub const CURSOR_BYTES: usize = 56;
pub(super) type Token = [u8; CURSOR_BYTES];

pub(super) fn identity(access: Access) -> Digest {
    let scope = access.head.authority.scope;
    let mut hash = Sha256::new();
    hash.update(b"ahadb/subscription/1\0");
    for id in [
        scope.deployment,
        scope.tenant,
        scope.database,
        scope.branch,
        scope.incarnation,
        scope.generation,
        access.subject,
        access.project,
    ] {
        hash.update(id.get().to_be_bytes());
    }
    hash.finalize().into()
}

impl Position {
    fn end(cut: u64) -> Self {
        Self {
            cut,
            member: u32::MAX,
            event: u32::MAX,
        }
    }

    pub fn is_end(self) -> bool {
        self == Self::end(self.cut)
    }
}

fn cursor(access: Access, upper: u64, root: Digest, position: Position) -> Token {
    let a = access.head.authority;
    let mut bytes = [0; CURSOR_BYTES];
    bytes[..8].copy_from_slice(&upper.to_be_bytes());
    bytes[8..16].copy_from_slice(&position.cut.to_be_bytes());
    bytes[16..20].copy_from_slice(&position.member.to_be_bytes());
    bytes[20..24].copy_from_slice(&position.event.to_be_bytes());
    let checksum = Sha256::new()
        .chain_update(b"ahadb/watch/1\0")
        .chain_update(identity(access))
        .chain_update(a.policy_epoch.to_be_bytes())
        .chain_update(a.acl_version.to_be_bytes())
        .chain_update(a.schema_version.to_be_bytes())
        .chain_update(root)
        .chain_update(&bytes[..24])
        .finalize();
    bytes[24..].copy_from_slice(&checksum);
    bytes
}

pub struct Page<'a> {
    source: &'a Projection,
    pub(super) grant: Access,
    pub(super) prior: Option<Token>,
    pub(super) next: Token,
    pub(super) items: Vec<&'a Event>,
    snapshot: u64,
    covered: Position,
}

impl Page<'_> {
    /// Check again before disclosing the page. An authorization change after
    /// the page was obtained cannot be repaired by just changing the grant.
    pub fn events<'a>(&'a self, ledger: &'a Ledger) -> Result<&'a [&'a Event]> {
        self.source.authorize(ledger, self.grant)?;
        Ok(&self.items)
    }

    pub fn snapshot_cut(&self) -> u64 {
        self.snapshot
    }

    pub fn covered_through(&self) -> Position {
        self.covered
    }

    pub fn resume(&self) -> &[u8] {
        &self.next
    }

    /// Only for a freshly authorized dispatcher on a live branch. The caller
    /// must stop acquiring dispatch grants when the branch is frozen or copied.
    pub fn deliver(&self, ledger: &Ledger, grant: Access, inbox: &mut Inbox) -> Result<Delivery> {
        if !grant.dispatch || self.grant != grant {
            return Err(Error::Denied);
        }
        self.source.authorize(ledger, grant)?;
        inbox.accept(self, &mut std::fs::File::sync_all)
    }
}

pub(super) fn upper_cut(bytes: &Token) -> u64 {
    u64::from_be_bytes(bytes[..8].try_into().expect("fixed upper cut"))
}

pub(super) fn boundary(bytes: &Token) -> Result<(u64, Position)> {
    let upper = upper_cut(bytes);
    let after = Position {
        cut: u64::from_be_bytes(bytes[8..16].try_into().expect("fixed cursor cut")),
        member: u32::from_be_bytes(bytes[16..20].try_into().expect("fixed member")),
        event: u32::from_be_bytes(bytes[20..24].try_into().expect("fixed event")),
    };
    if after.is_end() {
        if after.cut != upper {
            return Err(Error::Cursor);
        }
    } else if after.cut == 0 || after.cut > upper || after.member >= 16 || after.event != 0 {
        return Err(Error::Cursor);
    }
    Ok((upper, after))
}

impl Projection {
    fn resume_from(&self, access: Access, bytes: Token) -> Result<(u64, Position)> {
        let (upper, after) = boundary(&bytes)?;
        if upper > access.head.cut
            || bytes != cursor(access, upper, self.roots[upper as usize], after)
        {
            return Err(Error::Cursor);
        }
        if after.is_end() {
            // Completed snapshots (including trailing empty members) can
            // advance to the current upper bound on the next pull.
            return Ok((access.head.cut, after));
        }
        let at = self
            .events
            .binary_search_by_key(&after, |item| item.position)
            .map_err(|_| Error::Cursor)?;
        if !self.events[at].visible(access) {
            return Err(Error::Cursor);
        }
        Ok((upper, after))
    }

    pub fn page<'a>(
        &'a self,
        ledger: &Ledger,
        access: Access,
        previous: Option<&[u8]>,
        limit: u16,
    ) -> Result<Page<'a>> {
        self.authorize(ledger, access)?;
        if !(1..=256).contains(&limit) {
            return Err(Error::Invalid);
        }
        let prior = previous
            .map(Token::try_from)
            .transpose()
            .map_err(|_| Error::Cursor)?;
        let (upper, after) = match prior {
            Some(bytes) => self.resume_from(access, bytes)?,
            None => (access.head.cut, Position::end(0)),
        };
        let start = self.events.partition_point(|item| item.position <= after);
        let mut items = Vec::new();
        let mut covered = Position::end(upper);
        for item in &self.events[start..] {
            if item.position.cut > upper {
                break;
            }
            if item.visible(access) {
                if items.len() == usize::from(limit) {
                    covered = items
                        .last()
                        .map(|e: &&Event| e.position)
                        .expect("positive limit");
                    break;
                }
                items.push(item);
            }
        }
        Ok(Page {
            source: self,
            grant: access,
            prior,
            items,
            snapshot: upper,
            covered,
            next: cursor(access, upper, self.roots[upper as usize], covered),
        })
    }
}
