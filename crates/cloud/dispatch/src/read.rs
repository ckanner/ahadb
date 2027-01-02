//! Public reads have no filesystem path or dispatcher flag. The opaque cursor
//! authenticates a continuation; it is never proof of permission or delivery.
use super::*;
use ahadb_transaction::{
    Access as Grant, CURSOR_BYTES, Change, EventAnswer, EventError, EventQuery, Head, Position,
    Record,
};
use sha2::{Digest as _, Sha256};

const ROW: u8 = 1;
const SEARCH: u8 = 2;
const WATCH: u8 = 3;
const TAG_BYTES: usize = 32;
const INVALID: Outcome = Outcome::QueryInvalid;
const CURSOR: Outcome = Outcome::CursorInvalid;
const UNKNOWN: Outcome = Outcome::Unknown;
type Token = [u8; CURSOR_BYTES + TAG_BYTES];

pub(super) struct Read {
    pub(super) content: bool,
    project: Id,
    kind: Kind,
}

enum Kind {
    Row(u16),
    Search {
        model: Id,
        tag: Option<Id>,
        k: u16,
        embedding: Box<[u8]>,
    },
    Watch {
        key: Arc<hmac::Key>,
        previous: Option<Token>,
    },
}

impl Read {
    pub(super) fn parse(
        request: Request,
        body: &[u8],
        key: Option<&Arc<hmac::Key>>,
    ) -> Result<Self, Outcome> {
        let hex = body
            .strip_prefix(br#"{"event_query":""#)
            .and_then(|inside| inside.strip_suffix(br#""}"#))
            .ok_or(INVALID)?;
        let bytes = binary(hex).map_err(|_| INVALID)?;
        let fingerprint: [u8; 32] = Sha256::new()
            .chain_update(b"ahadb/query/1\0")
            .chain_update(&bytes)
            .finalize()
            .into();
        if fingerprint != request.fingerprint {
            return Err(Outcome::IdentityMismatch);
        }
        let (header, value) = bytes.split_first_chunk::<17>().ok_or(INVALID)?;
        let project = id(&header[1..]).ok_or(INVALID)?;
        let kind = match (header[0], value) {
            (ROW, [a, b]) => {
                let task = u16::from_be_bytes([*a, *b]);
                if !(1..=ahadb_owner::MAX_TASKS).contains(&task) {
                    return Err(INVALID);
                }
                Kind::Row(task)
            }
            (SEARCH, _) => {
                let (fields, vector) = value.split_first_chunk::<34>().ok_or(INVALID)?;
                let model = id(&fields[..16]).ok_or(INVALID)?;
                let tag = id(&fields[16..32]);
                let k = u16::from_be_bytes([fields[32], fields[33]]);
                if !(1..=256).contains(&k) || !matches!(vector.len(), 2048 | 6144) {
                    return Err(INVALID);
                }
                // The projection performs the finite, nonzero and model checks.
                Kind::Search {
                    model,
                    tag,
                    k,
                    embedding: vector.into(),
                }
            }
            (WATCH, _) => Kind::Watch {
                key: key.ok_or(Outcome::Denied)?.clone(),
                previous: if value.is_empty() {
                    None
                } else {
                    Some(value.try_into().map_err(|_| CURSOR)?)
                },
            },
            _ => return Err(INVALID),
        };
        Ok(Self {
            project,
            kind,
            content: false,
        })
    }

    pub(super) fn project(&self) -> Id {
        self.project
    }
    pub(super) fn task(&self) -> Option<u16> {
        match self.kind {
            Kind::Row(task) => Some(task),
            _ => None,
        }
    }

    /// Only after authentication and authorization for this exact project.
    pub(super) fn verify(&self, route: Authority, request: Request) -> Result<(), Outcome> {
        if let Kind::Watch {
            key,
            previous: Some(token),
        } = &self.kind
        {
            let (cursor, tag) = token.split_at(CURSOR_BYTES);
            let message = self.message(route, request, cursor);
            hmac::verify(key, &message, tag).map_err(|_| CURSOR)?;
        }
        Ok(())
    }

    // A change of elected owner alone need not invalidate a frozen page.
    // A new placement, request window, policy or schema must invalidate it.
    fn message(&self, route: Authority, request: Request, cursor: &[u8]) -> Vec<u8> {
        let mut bytes = Vec::from(b"ahadb/public-watch/1\0");
        let s = route.scope;
        for id in [
            s.deployment,
            s.tenant,
            s.database,
            s.branch,
            s.incarnation,
            s.generation,
            route.group,
            route.group_incarnation,
            request.key.subject,
            self.project,
        ] {
            bytes.extend(id.get().to_be_bytes());
        }
        for epoch in [
            route.placement_epoch,
            route.policy_epoch,
            route.acl_version,
            route.schema_version,
            request.key.epoch,
        ] {
            bytes.extend(epoch.to_be_bytes());
        }
        bytes.extend(cursor);
        bytes
    }

    pub(super) fn bind(&self, head: Head, subject: Id) -> EventQuery {
        let access = Grant {
            head,
            subject,
            project: self.project,
            dispatch: false,
        };
        match &self.kind {
            Kind::Row(task) => EventQuery::Row {
                access,
                task: *task,
            },
            Kind::Search {
                model,
                tag,
                k,
                embedding,
            } => EventQuery::Search {
                access,
                model: *model,
                tag: *tag,
                k: *k,
                embedding: embedding.clone(),
            },
            Kind::Watch { previous, .. } => EventQuery::Watch {
                access,
                previous: previous.map(|p| p[..CURSOR_BYTES].try_into().expect("cursor width")),
                limit: 1,
            },
        }
    }

    pub(super) fn encode(
        &self,
        head: Head,
        request: Request,
        result: Result<EventAnswer, EventError>,
    ) -> Reply {
        let mut data = Vec::new();
        let answer = result.map_err(|error| match error {
            EventError::Cursor => CURSOR,
            EventError::Invalid => INVALID,
            EventError::Denied | EventError::Decision(Reason::Denied) => Outcome::Denied,
            _ => UNKNOWN,
        })?;
        match (&self.kind, answer) {
            (Kind::Row(task), EventAnswer::Row(row)) => {
                data.push(ROW);
                if let Some(r) = row {
                    if r.task != *task || matches!(r.change, Change::Delete { .. }) {
                        return Err(UNKNOWN);
                    }
                    self.record(&mut data, &r, request.key.subject, head.cut)?;
                }
            }
            (Kind::Search { k, .. }, EventAnswer::Hits(hits)) => {
                if hits.len() > usize::from(*k) {
                    return Err(UNKNOWN);
                }
                data.push(SEARCH);
                for hit in hits {
                    if !hit.score.is_finite() {
                        return Err(UNKNOWN);
                    }
                    data.extend(hit.task.to_be_bytes());
                    data.extend(hit.revision.to_be_bytes());
                    data.extend(hit.stamp.to_be_bytes());
                    data.extend(hit.score.to_be_bytes());
                }
            }
            (
                Kind::Watch { key, .. },
                EventAnswer::Page {
                    snapshot_cut,
                    covered_through,
                    resume,
                    events,
                },
            ) => {
                data.push(WATCH);
                data.extend(snapshot_cut.to_be_bytes());
                position(&mut data, covered_through);
                let covered = if covered_through.is_end() {
                    covered_through.cut == snapshot_cut
                } else {
                    events
                        .first()
                        .is_some_and(|r| r.position == covered_through)
                };
                if snapshot_cut > head.cut
                    || !covered
                    || data[1..] != resume[..24]
                    || events.len() > 1
                {
                    return Err(UNKNOWN);
                }
                let message = self.message(head.authority, request, &resume);
                data.extend(resume);
                data.extend(hmac::sign(key, &message).as_ref());
                if let Some(r) = events.first() {
                    self.record(&mut data, r, request.key.subject, snapshot_cut)?;
                }
            }
            // Includes any internal resolution, install or delivery response.
            _ => return Err(UNKNOWN),
        }
        let mut json = format!(r#"{{"cut":"{}","event_result":""#, head.cut).into_bytes();
        let digits = b"0123456789abcdef";
        json.reserve(data.len() * 2 + 2);
        for b in data {
            json.extend([digits[usize::from(b >> 4)], digits[usize::from(b & 15)]]);
        }
        json.extend(br#""}"#);
        Ok(json.into())
    }

    fn record(
        &self,
        data: &mut Vec<u8>,
        r: &Record,
        subject: Id,
        upper: u64,
    ) -> Result<(), Outcome> {
        if (matches!(r.change, Change::Content { .. }) && !self.content)
            || r.request.key.subject != subject
            || r.change.project() != self.project
            || !(1..=upper).contains(&r.position.cut)
        {
            return Err(UNKNOWN);
        }
        position(data, r.position);
        data.extend(r.task.to_be_bytes());
        data.extend(r.revision.to_be_bytes());
        data.extend(r.stamp.to_be_bytes());
        data.extend(r.operation.id.get().to_be_bytes());
        data.extend(r.change.encode().map_err(|_| UNKNOWN)?);
        Ok(())
    }
}

fn id(bytes: &[u8]) -> Option<Id> {
    Id::new(u128::from_be_bytes(bytes.try_into().expect("id width")))
}

fn position(out: &mut Vec<u8>, position: Position) {
    out.extend(position.cut.to_be_bytes());
    out.extend(position.member.to_be_bytes());
    out.extend(position.event.to_be_bytes());
}
