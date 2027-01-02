//! Catch-up is isolated from client admission and the Raft receive budget.
//! Per group: at most one sender, one receiver, one outstanding credit,
//! and two recently observed cuts per configured remote.
use super::*;
use ahadb_consensus::{Certificate, Download, ELECTION_TICKS, Fragment, Request, Sender, Ticket};
use ahadb_peer::{Arrival, Delivery, PeerSession, Transfer};
use ahadb_replica::Permit;

#[path = "tests.rs"]
mod tests;

const TICKS: usize = ELECTION_TICKS * 3;

struct Outgoing {
    request: Request,
    session: PeerSession,
    sender: Sender,
    next: u32,
    remaining: usize,
}

enum Grant {
    Direct([PeerSession; 2]),
    Signed(PeerSession, Box<Permit>),
}

struct Offer {
    session: PeerSession,
    ticket: Ticket,
    permit: Option<Box<Permit>>,
}

struct Incoming {
    grant: Grant,
    ticket: Ticket,
    next: u32,
    download: Download,
}

#[derive(Default)]
pub(super) struct Route {
    proofs: [Vec<(PeerSession, Proof)>; 3],
    offer: Option<Offer>,
    incoming: Option<Box<Incoming>>,
    remaining: usize,
    outgoing: Option<Outgoing>,
    after: u64,
}

fn current([a, b]: [PeerSession; 2], active: impl Fn(PeerSession) -> bool) -> bool {
    // The rolling transport never reuses a session. Sampling the first
    // session twice establishes a common live instant for the pair.
    active(a) && active(b) && active(a)
}

impl Host {
    pub(super) fn catch_up(&mut self, net: &mut Network, tick: bool) -> Result<bool> {
        // Alternate an export opportunity after a final fragment, even
        // if another group keeps receiving complete one-fragment images.
        let export = std::mem::take(&mut self.reserve_export);
        let mut more = export;
        let mut allow_image = true;
        let limit = if export { 0 } else { TRANSFER_BUDGET };
        for i in 0..limit {
            let Some(item) = net.try_recv_delivery() else {
                break;
            };
            let terminal = match &item {
                Delivery::Ordinary(Arrival {
                    event: Transfer::Chunk(c),
                    ..
                }) => {
                    let f = c.fragment();
                    f.offset as usize + f.bytes.len() == f.ticket.length as usize
                }
                _ => false,
            };
            self.route(net, item)?;
            // A final image can require full hashing, restore and durable
            // publication. Yield to foreground work before another one.
            if terminal {
                allow_image = false;
                self.reserve_export = true;
                more = true;
                break;
            }
            more = i + 1 == TRANSFER_BUDGET;
        }
        // Use one rotating slot for full exports and confirmation reads.
        let selected = self.image_cursor;
        if allow_image {
            self.image_cursor = (selected + 1) % self.transfers.len();
        }
        for (i, (group, route)) in self.transfers.iter_mut().enumerate() {
            let replica = self.groups.get_mut(group).expect("configured rejoin group");
            route.turn(
                net,
                replica,
                &mut self.stats,
                tick,
                allow_image && i == selected,
            )?;
        }
        Ok(more)
    }

    fn route(&mut self, net: &Network, item: Delivery) -> Result<()> {
        match item {
            Delivery::Ordinary(a) => self.deliver(net, a),
            Delivery::Endorsed {
                session,
                proof,
                signature,
            } => {
                if net.transfer_active(session) && proof.statement().identity == session.source() {
                    self.groups
                        .get_mut(&proof.statement().group)
                        .ok_or(Error::UnknownGroup)?
                        .accept_attested(proof, signature)?;
                }
                Ok(())
            }
            Delivery::Certified {
                session,
                ticket,
                signatures,
            } => {
                if net.transfer_active(session)
                    && let Some(permit) = self
                        .groups
                        .get(&ticket.group)
                        .ok_or(Error::UnknownGroup)?
                        .verify_offer(session.source(), ticket, signatures)
                {
                    self.transfers
                        .get_mut(&ticket.group)
                        .ok_or(Error::Installation)?
                        .admit(session, ticket, Some(Box::new(permit)));
                }
                Ok(())
            }
        }
    }

    fn deliver(&mut self, net: &Network, item: Arrival) -> Result<()> {
        use Transfer::*;
        let session = item.session;
        if !net.transfer_active(session) {
            return Ok(());
        }
        let group = match &item.event {
            Proof(p) => p.statement().group,
            Offer(t) | Pull { ticket: t, .. } => t.group,
            Chunk(c) => c.fragment().ticket.group,
            Receipt(r) => r.statement().0.group,
        };
        let replica = self.groups.get_mut(&group).ok_or(Error::UnknownGroup)?;
        if let Proof(p) = &item.event {
            replica.accept_proof(*p)?;
        }
        let Some(route) = self.transfers.get_mut(&group) else {
            return Ok(());
        };
        match item.event {
            Proof(p) => route.remember(session, p),
            Offer(ticket) => route.admit(session, ticket, None),
            Pull { ticket, offset } => {
                let status = replica.status()?;
                if status.leader && status.progress.term == ticket.term {
                    return route.pull(net, &mut self.stats, session, ticket, offset);
                }
            }
            Chunk(c) => return route.chunk(net, replica, &mut self.stats, session, c.fragment()),
            Receipt(r) => {
                if route.matches(session, r.statement().0) {
                    let out = route.outgoing.take().expect("current flight");
                    return replica
                        .report_snapshot(out.request, Some(r))
                        .map_err(Error::from);
                }
            }
        }
        Ok(())
    }
}

impl Route {
    fn admit(&mut self, session: PeerSession, ticket: Ticket, permit: Option<Box<Permit>>) {
        self.incoming = None;
        self.offer = Some(Offer {
            session,
            ticket,
            permit,
        });
        self.remaining = TICKS;
    }

    fn matches(&self, session: PeerSession, ticket: Ticket) -> bool {
        self.outgoing
            .as_ref()
            .is_some_and(|o| (o.session, o.sender.ticket()) == (session, ticket))
    }

    fn remember(&mut self, session: PeerSession, p: Proof) {
        let previous = &mut self.proofs[session.source().node.get() as usize - 1];
        previous.retain(|&(s, v)| s == session && v.statement().index != p.statement().index);
        if previous.len() == 2 {
            previous.remove(0);
        }
        previous.push((session, p));
    }

    fn turn(
        &mut self,
        net: &Network,
        replica: &mut Replica,
        stats: &mut Activity,
        tick: bool,
        allow_image: bool,
    ) -> Result<()> {
        let status = replica.status()?;
        let signed = replica.attestation().is_some();
        let sender = if signed { status.leader } else { status.ready };
        let elapsed = usize::from(tick);
        self.remaining = self.remaining.saturating_sub(elapsed);
        if self.remaining == 0 || status.leader {
            self.offer = None;
            self.incoming = None;
        }
        if let Some(out) = &mut self.outgoing {
            out.remaining -= elapsed;
            if out.remaining == 0
                || !sender
                || out.request.term != status.progress.term
                || !net.transfer_active(out.session)
                || replica.certified().map(|c| c.index()) != Some(out.request.index)
            {
                replica.report_snapshot(out.request, None)?;
                self.outgoing = None;
            }
        }
        if !allow_image {
            return Ok(());
        }
        if sender && self.outgoing.is_none() {
            let next = if signed {
                replica
                    .offer_attested(self.after)
                    .map(|entry| entry.map(|(r, s, v)| (r, s, Some(v))))
            } else {
                replica
                    .offer_snapshot(self.after)
                    .map(|entry| entry.map(|(r, s)| (r, s, None)))
            };
            return next.map_err(Error::from).and_then(|next| {
                let Some((request, sender, signatures)) = next else {
                    return Ok(());
                };
                self.after = request.target;
                let sent = match signatures {
                    Some(set) => net.try_send_certified(&sender, &set),
                    None => net.try_send_snapshot(&sender),
                };
                match sent {
                    Ok(session) => {
                        stats.queued = stats.queued.saturating_add(1);
                        self.outgoing = Some(Outgoing {
                            request,
                            session,
                            sender,
                            next: 0,
                            remaining: TICKS,
                        });
                        Ok(())
                    }
                    Err(e) => {
                        // Release the Raft flight even if the cause is a fatal
                        // local protocol error rather than transient backpressure.
                        let retired = replica.report_snapshot(request, None);
                        stats.account(Err(e)).and(retired.map_err(Error::from))
                    }
                }
            });
        }
        if let Some(offer) = self.offer.take() {
            let Offer {
                session,
                ticket,
                permit,
            } = offer;
            if let Some(permit) = permit {
                return self.begin_attested(net, replica, stats, session, ticket, permit);
            }
            return self.begin(net, replica, stats, session, ticket);
        }
        Ok(())
    }

    fn begin_attested(
        &mut self,
        net: &Network,
        replica: &mut Replica,
        stats: &mut Activity,
        session: PeerSession,
        ticket: Ticket,
        permit: Box<Permit>,
    ) -> Result<()> {
        if !net.transfer_active(session) {
            return Ok(());
        }
        let source = session.source();
        if !replica.accepts_snapshot(ticket)? {
            return send_receipt(
                net,
                stats,
                session,
                replica.confirm_attested(source, ticket, &permit),
            );
        }
        let Ok(download) = Download::new(source, ticket.target, ticket, permit.votes()) else {
            return Ok(());
        };
        self.start(
            net,
            stats,
            session,
            ticket,
            download,
            Grant::Signed(session, permit),
        )
    }

    fn begin(
        &mut self,
        net: &Network,
        replica: &mut Replica,
        stats: &mut Activity,
        session: PeerSession,
        ticket: Ticket,
    ) -> Result<()> {
        let (local, roster, _) = replica.binding().expect("rotating replica");
        let source = session.source();
        // Rechecking a durable image requires no new install. A second
        // remote may have disappeared after the original receipt was lost.
        if let Some(active) = replica
            .certified()
            .filter(|c| c.covers(source, local, ticket))
        {
            if !net.transfer_active(session) {
                return Ok(());
            }
            return send_receipt(
                net,
                stats,
                session,
                replica.confirm_snapshot(source, ticket, &active),
            );
        }
        let mut votes = self.proofs.iter().filter_map(|items| {
            items
                .iter()
                .find(|(_, p)| p.statement().index == ticket.index)
        });
        let (Some(&(a, x)), Some(&(b, y))) = (votes.next(), votes.next()) else {
            self.offer = Some(Offer {
                session,
                ticket,
                permit: None,
            });
            return Ok(());
        };
        let sources = [a, b];
        if !sources.contains(&session) || !current(sources, |s| net.transfer_active(s)) {
            return Ok(());
        }
        let cert = Certificate::new(roster, &[x, y]).map_err(|_| Error::Installation)?;
        let Ok(download) = Download::new(source, local, ticket, cert) else {
            return Ok(());
        };
        if replica.accepts_snapshot(ticket)? {
            return self.start(
                net,
                stats,
                session,
                ticket,
                download,
                Grant::Direct(sources),
            );
        }
        let ack = replica.confirm_snapshot(source, ticket, &cert);
        send_receipt(net, stats, session, ack)
    }

    fn start(
        &mut self,
        net: &Network,
        stats: &mut Activity,
        session: PeerSession,
        ticket: Ticket,
        download: Download,
        grant: Grant,
    ) -> Result<()> {
        stats
            .account(net.try_pull(session, ticket, 0))
            .inspect(|()| {
                self.incoming = Some(Box::new(Incoming {
                    grant,
                    ticket,
                    next: 0,
                    download,
                }));
            })
    }

    fn pull(
        &mut self,
        net: &Network,
        stats: &mut Activity,
        session: PeerSession,
        ticket: Ticket,
        offset: u32,
    ) -> Result<()> {
        if self.matches(session, ticket) {
            let out = self.outgoing.as_mut().expect("current flight");
            if offset == out.next {
                return stats
                    .account(net.try_send_fragment(session, &out.sender, ticket, offset))
                    .inspect(|()| {
                        out.next += ahadb_consensus::CHUNK_BYTES as u32;
                    });
            }
        }
        Ok(())
    }

    fn chunk(
        &mut self,
        net: &Network,
        replica: &mut Replica,
        stats: &mut Activity,
        session: PeerSession,
        f: Fragment<'_>,
    ) -> Result<()> {
        let Some(mut rx) = self.incoming.take() else {
            return Ok(());
        };
        if rx.ticket != f.ticket {
            self.incoming = Some(rx);
            return Ok(());
        }
        let authorized = match &rx.grant {
            Grant::Direct(sources) => sources.contains(&session),
            Grant::Signed(source, _) => *source == session,
        };
        if !authorized || rx.download.push(session.source(), f).is_err() {
            return Ok(());
        }
        rx.next += f.bytes.len() as u32;
        if rx.next < rx.ticket.length {
            return stats
                .account(net.try_pull(session, rx.ticket, rx.next))
                .inspect(|()| self.incoming = Some(rx));
        }
        let Incoming {
            grant, download, ..
        } = *rx;
        let Ok(image) = download.finish() else {
            return Ok(());
        };
        let ack = match grant {
            Grant::Direct(sources) if current(sources, |s| net.transfer_active(s)) => {
                replica.install_snapshot(image)
            }
            Grant::Signed(source, permit) if net.transfer_active(source) => {
                replica.install_attested(image, *permit)
            }
            _ => return Ok(()),
        };
        send_receipt(net, stats, session, ack)
    }
}

fn send_receipt(
    net: &Network,
    stats: &mut Activity,
    session: PeerSession,
    ack: ahadb_transaction::Result<Option<ahadb_consensus::Receipt>>,
) -> Result<()> {
    match ack {
        Ok(Some(r)) => stats.account(net.try_send_receipt(session, r)),
        Ok(None) => Ok(()),
        Err(e) => Err(e.into()),
    }
}
