// SPDX-License-Identifier: Apache-2.0
//! The change feed over TCP (protocol version 18), as `tsdbc_feed` in `client/tsdb_client.c`: FEED_SUBSCRIBE is
//! answered by a stream of event frames with status 0 until the first frame with another status. A caller that stops
//! sends CANCEL and reads the stream to that frame. A subscription is never sent again by itself: the caller has seen
//! events by then, and only the caller knows which position it has stored.

use std::collections::HashMap;

use super::*;
use crate::feed::{
    FEED_SLOT_ALL_VOLUMES, FEED_SLOT_FROM_OLDEST, FEED_SLOT_RESET, FEED_SLOT_RESYNCED, FeedChange, FeedCursor, FeedEvent, FeedInfo, FeedOpts,
    FeedOrigin, FeedSlotInfo, FeedSlotSpec, FeedSlotVolInfo, Groups, feed_lists,
};

/// The header of an event frame (`TSDB_FEED_WIRE_EVENT`) and FEED_INFO's record (`TSDB_FEED_INFO_REC`).
const EVENT: usize = 56;
const INFO_REC: usize = 72;
const MAX_IDS: usize = 1 << 20;
const MAX_SELECTORS: usize = 1024;
const MAX_PATTERN: usize = 1024;

/// What `decode` keeps between events: the names the stream has given, and the buffers of the rows.
struct State {
    names: HashMap<SeriesId, String>,
    groups: Groups,
    ts: Vec<i64>,
    values: Column,
}

impl Client {
    /// Follows the change feed: `f` is called with every write of the selected series, in the order that decides
    /// last-write-wins within a volume, once a crash can no longer take the write back. The call returns when `f`
    /// answers [`ControlFlow::Break`] (`Ok`), or with an error; it blocks this connection meanwhile, so a consumer
    /// has a connection of its own.
    ///
    /// Store the last [`FeedEvent::cursor`] of every volume, those of [`FeedChange::Position`] too (not of
    /// [`FeedChange::End`]), with what the events were applied to, and pass them all in [`FeedOpts::cursors`] to go on
    /// after a restart. Delivery is at least once: what follows a stored position comes again, with the same numbers.
    /// Twice does no harm to a series with unique timestamps only ([`FeedEvent::series_flags`]); for the others store
    /// the position in the same transaction as the rows. The feed has to be on (`tsdb DIR feed enable`); who follows a
    /// series needs the right to read it.
    ///
    /// A connection that an earlier call lost is made again first when [`ReconnectOptions`] is enabled. One that breaks
    /// during the feed ends it with [`Error::Io`]: the subscription is never sent again by itself. The server
    /// sends something every 5 seconds, so a [`set_timeout`](Client::set_timeout) well above that notices a dead one.
    ///
    /// ```no_run
    /// use std::ops::ControlFlow;
    /// use tsdb_client::{Client, FeedChange, FeedCursor, FeedOpts};
    ///
    /// # fn load() -> Vec<FeedCursor> { vec![] }
    /// # fn store(_: FeedCursor) {}
    /// let mut c = Client::connect("127.0.0.1:7070")?;
    /// let at = load(); // one per volume; empty the first time: then from the oldest event kept
    /// c.feed(&FeedOpts { cursors: &at, from_oldest: true, ..FeedOpts::default() }, |ev| {
    ///     if let FeedChange::Rows { ts, values, .. } = ev.change {
    ///         println!("{}: {} rows from {} ({:?})", ev.name, ts.len(), ts[0], values.value_type());
    ///     }
    ///     if !matches!(ev.change, FeedChange::End(_)) {
    ///         store(ev.cursor); // in the place of the one stored for ev.cursor.volume
    ///     }
    ///     ControlFlow::Continue(())
    /// })?;
    /// # Ok::<(), tsdb_client::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// The status of the last volume's [`FeedChange::End`] once every volume ended ([`Status::FeedGone`],
    /// [`Status::FeedReset`], [`Status::Invalid`] without a feed); [`Status::Unavailable`] when the server stops,
    /// [`Status::NoMem`] when it already serves as many streams as `--feed-streams` allows; [`Status::Auth`] when the
    /// user was dropped; [`Error::Io`] when the connection is lost: call it again with the stored positions (after
    /// [`reconnect`](Client::reconnect), unless [`ReconnectOptions`] is enabled). [`Status::Invalid`] from a server
    /// older than 0.14 (nothing is sent). [`Error::InvalidArgument`] for an empty list of ids, selectors or volumes.
    pub fn feed<F>(&mut self, opts: &FeedOpts<'_>, mut f: F) -> Result<()>
    where
        F: FnMut(&FeedEvent<'_>) -> ControlFlow<()>,
    {
        self.run(|c| c.feed_stream(None, opts, &mut f))
    }

    /// Follows the change feed resuming from durable slot `slot` (Protocol 19).
    pub fn feed_slot<F>(&mut self, slot: &str, opts: &FeedOpts<'_>, mut f: F) -> Result<()>
    where
        F: FnMut(&FeedEvent<'_>) -> ControlFlow<()>,
    {
        self.run(|c| c.feed_stream(Some(slot), opts, &mut f))
    }

    /// Advances durable change-feed slot `name` on the given volume cursors (Protocol 19).
    pub fn feed_advance(&mut self, name: &str, cursors: &[FeedCursor], flags: u32) -> Result<()> {
        if name.is_empty() || name.len() > 128 || cursors.is_empty() || (flags & !FEED_SLOT_RESYNCED) != 0 {
            return Err(Error::InvalidArgument("invalid feed_advance arguments".into()));
        }
        self.run(|c| {
            c.wait_inner()?;
            c.require_v19()?;
            let pad = (8 - (name.len() % 8)) % 8;
            c.request(Op::FeedAdvance, |b| {
                b.u32(flags)
                    .u16(name.len() as u16)
                    .u16(0)
                    .u32(cursors.len() as u32)
                    .u32(0)
                    .bytes(name.as_bytes())
                    .bytes(&[0u8; 8][..pad]);
                for cur in cursors {
                    b.bytes(&cur.to_bytes());
                }
            })
        })
    }

    /// Creates (or with `FEED_SLOT_RESET`, resets) a durable change-feed slot (Protocol 19).
    pub fn feed_slot_create(&mut self, spec: &FeedSlotSpec<'_>, mut flags: u32) -> Result<Vec<FeedCursor>> {
        let owner = spec.owner.unwrap_or("");
        if spec.name.is_empty()
            || spec.name.len() > 128
            || owner.len() > 128
            || (flags & !(FEED_SLOT_ALL_VOLUMES | FEED_SLOT_RESET | FEED_SLOT_FROM_OLDEST)) != 0
        {
            return Err(Error::InvalidArgument("invalid feed_slot_create spec".into()));
        }
        let vols = match spec.volumes {
            Some([]) if (flags & (FEED_SLOT_ALL_VOLUMES | FEED_SLOT_RESET)) == 0 => {
                return Err(Error::InvalidArgument("volumes list must not be empty (None is all volumes)".into()));
            }
            Some(v) => v,
            None => {
                flags |= FEED_SLOT_ALL_VOLUMES;
                &[]
            }
        };
        self.run(|c| {
            c.wait_inner()?;
            c.require_v19()?;
            let str_len = spec.name.len() + owner.len();
            let pad = (8 - (str_len % 8)) % 8;
            c.request(Op::FeedSlotCreate, |b| {
                b.u32(flags)
                    .u16(spec.name.len() as u16)
                    .u16(owner.len() as u16)
                    .u32(vols.len() as u32)
                    .u32(0)
                    .i64(spec.max_age_s)
                    .u64(spec.max_bytes)
                    .bytes(spec.name.as_bytes())
                    .bytes(owner.as_bytes())
                    .bytes(&[0u8; 8][..pad]);
                for v in vols {
                    b.u32(*v);
                }
            })?;
            let mut r = Cursor::new(&c.body);
            let n = r.u32()? as usize;
            r.take(4)?;
            if !r.holds(n, 24, 0) {
                return Err(Error::Protocol(format!("FEED_SLOT_CREATE reply of {} bytes", c.body.len())));
            }
            let mut out = Vec::with_capacity(n);
            for _ in 0..n {
                let raw: [u8; 24] = r.take(24)?.try_into().expect("24 bytes");
                out.push(FeedCursor::from_bytes(raw));
            }
            Ok(out)
        })
    }

    /// Drops durable change-feed slot `name` (Protocol 19).
    pub fn feed_slot_drop(&mut self, name: &str) -> Result<()> {
        if name.is_empty() || name.len() > 128 {
            return Err(Error::InvalidArgument("invalid slot name".into()));
        }
        self.run(|c| {
            c.wait_inner()?;
            c.require_v19()?;
            c.request(Op::FeedSlotDrop, |b| {
                b.u16(name.len() as u16).u16(0).bytes(name.as_bytes());
            })
        })
    }

    /// Lists durable change-feed slots visible to this caller (Protocol 19).
    pub fn feed_slot_list(&mut self) -> Result<Vec<FeedSlotInfo>> {
        self.run_read(|c| {
            c.wait_inner()?;
            c.require_v19()?;
            c.request(Op::FeedSlotList, |_| {})?;
            let mut r = Cursor::new(&c.body);
            let ns = r.u32()? as usize;
            r.take(4)?;
            if ns > r.remaining() / 48 {
                return Err(Error::Protocol(format!("FEED_SLOT_LIST of {} bytes for {ns} slots", c.body.len())));
            }
            let mut out = Vec::with_capacity(ns);
            for _ in 0..ns {
                let slot_id = r.u64()?;
                let (state, flags, inv_reason, nv) = (r.u32()?, r.u32()?, r.u32()?, r.u32()? as usize);
                let (max_age_s, max_bytes) = (r.i64()?, r.u64()?);
                let (nl, ol) = (r.u16()? as usize, r.u16()? as usize);
                r.take(4)?;
                let pad = (8 - ((nl + ol) % 8)) % 8;
                let name = String::from_utf8_lossy(r.take(nl)?).into_owned();
                let owner = String::from_utf8_lossy(r.take(ol)?).into_owned();
                r.take(pad)?;
                if nv > r.remaining() / 56 {
                    return Err(Error::Protocol(format!("FEED_SLOT_LIST truncated for {nv} volumes")));
                }
                let mut volumes = Vec::with_capacity(nv);
                for _ in 0..nv {
                    let (volume, vst, vinv, check) = (r.u32()?, r.u32()?, r.u32()?, r.u32()?);
                    let (feed_id, event, lag_events, lag_ms, held_bytes) =
                        (r.u64()?, r.u64()?, r.u64()?, r.u64()?, r.u64()?);
                    volumes.push(FeedSlotVolInfo {
                        volume,
                        state: vst,
                        inv_reason: vinv,
                        check,
                        feed_id,
                        event,
                        lag_events,
                        lag_ms,
                        held_bytes,
                    });
                }
                out.push(FeedSlotInfo { name, owner, slot_id, state, flags, inv_reason, max_age_s, max_bytes, volumes });
            }
            if r.remaining() != 0 {
                return Err(Error::Protocol(format!("FEED_SLOT_LIST trailing {} bytes", r.remaining())));
            }
            Ok(out)
        })
    }

    /// The change feed of every volume (empty: of a server without volumes): whether it is on, what it keeps and its
    /// newest event, which tells a consumer how far behind it is.
    ///
    /// # Errors
    ///
    /// [`Status::Invalid`] from a server older than 0.14.
    pub fn feed_info(&mut self) -> Result<Vec<FeedInfo>> {
        self.run_read(|c| {
            c.wait_inner()?;
            c.require_v18()?;
            c.request(Op::FeedInfo, |_| {})?;
            let mut r = Cursor::new(&c.body);
            let n = r.u32()? as usize;
            r.take(4)?;
            if !r.holds(n, INFO_REC, 0) {
                return Err(Error::Protocol(format!("FEED_INFO of {} bytes for {n} volumes", c.body.len())));
            }
            let mut out = Vec::with_capacity(n);
            for _ in 0..n {
                let (volume, on) = (r.u32()?, r.u32()? != 0);
                let (feed_id, floor_event, last_event) = (r.u64()?, r.u64()?, r.u64()?);
                let (retention_s, min_free_pct, max_bytes) = (r.u32()?, r.u32()?, r.u64()?);
                let (retained_segments, retained_bytes) = (r.u64()?, r.u64()?);
                r.take(8)?;
                out.push(FeedInfo {
                    volume,
                    on,
                    feed_id,
                    floor_event,
                    last_event,
                    retention_s,
                    min_free_pct,
                    max_bytes,
                    retained_segments,
                    retained_bytes,
                });
            }
            Ok(out)
        })
    }

    fn require_v18(&self) -> Result<()> {
        if self.server_version() < 18 {
            return Err(Error::Server(Status::Invalid));
        }
        Ok(())
    }

    fn require_v19(&self) -> Result<()> {
        if self.server_version() < 19 {
            return Err(Error::Server(Status::Invalid));
        }
        Ok(())
    }

    fn feed_stream(
        &mut self,
        slot: Option<&str>,
        o: &FeedOpts<'_>,
        f: &mut dyn FnMut(&FeedEvent<'_>) -> ControlFlow<()>,
    ) -> Result<()> {
        self.wait_inner()?;
        self.require_v18()?;
        let slot_bytes = match slot {
            Some(s) => {
                if s.is_empty() || s.len() > 128 {
                    return Err(Error::InvalidArgument("slot name must be 1..128 bytes".into()));
                }
                self.require_v19()?;
                s.as_bytes()
            }
            None => b"",
        };
        let (ids, selectors, volumes) = feed_lists(o)?;
        if ids.len() > MAX_IDS || selectors.len() > MAX_SELECTORS {
            return Err(Error::InvalidArgument(format!(
                "a subscription takes at most {MAX_IDS} ids and {MAX_SELECTORS} selectors"
            )));
        }
        if let Some(s) = selectors.iter().find(|s| s.text().len() > MAX_PATTERN || s.kind() > 3) {
            return Err(Error::InvalidArgument(format!(
                "selector {s} is of an unknown kind or longer than 1024 bytes"
            )));
        }
        if o.replica_ok {
            self.require_v19()?;
        }
        let wire_flags = (o.from_oldest as usize) | (if o.replica_ok { 2 } else { 0 });
        let b = self.req_begin(Op::FeedSubscribe);
        for n in [wire_flags, volumes.len(), ids.len(), selectors.len(), o.cursors.len(), slot_bytes.len()] {
            b.u32(u32::try_from(n).map_err(|_| Error::InvalidArgument("a list is too long".into()))?);
        }
        for c in o.cursors {
            b.bytes(&c.to_bytes());
        }
        for id in ids {
            b.u64(*id);
        }
        for v in volumes {
            b.u32(*v);
        }
        for s in selectors {
            b.u8(s.kind()).u8(0).u16(s.text().len() as u16).bytes(s.text().as_bytes());
        }
        if !slot_bytes.is_empty() {
            b.bytes(slot_bytes);
        }
        let id = self.reply_id;
        self.send()?;
        let mut st = State::new();
        let mut stopped = false;
        loop {
            let code = self.read_frame()?;
            if code != 0 {
                self.reply_id = self.reply_id.wrapping_add(1);
                return if stopped { Ok(()) } else { Err(Error::Server(Status::from_code(code))) };
            }
            if stopped {
                continue;
            }
            if let Some(ev) = st.decode(&self.body)?
                && f(&ev).is_break()
            {
                stopped = true;
                self.send_cancel(id)?;
            }
        }
    }
}

impl State {
    fn new() -> State {
        State {
            names: HashMap::new(),
            groups: Groups::default(),
            ts: Vec::new(),
            values: Column::empty(ValueType::Float32),
        }
    }

    /// One event frame; `None` for one the caller does not see (a series' name, a kind of a later version).
    fn decode(&mut self, b: &[u8]) -> Result<Option<FeedEvent<'_>>> {
        let bad = |what: &str| Error::Protocol(format!("feed event of {} bytes: {what}", b.len()));
        let mut r = Cursor::new(b);
        let (kind, orig_raw, hdr_ty, flags) = (r.u8()?, r.u8()?, r.u8()?, r.u8()?);
        let origin = FeedOrigin::from_code(orig_raw & 0x0f);
        let slot_flags = u32::from((orig_raw >> 4) & 0x0f);
        let (volume, check, status) = (r.u32()?, r.u32()?, r.u32()? as i32);
        let (feed_id, event, group_last) = (r.u64()?, r.u64()?, r.u64()?);
        let (commit_ms, series) = (r.i64()?, r.u64()?);
        debug_assert_eq!(b.len() - r.remaining(), EVENT);
        if kind == 6 {
            if series == 0 {
                return Err(bad("a name without a series"));
            }
            let name = r.take(r.remaining())?;
            self.names.entry(series).or_insert_with(|| String::from_utf8_lossy(name).into_owned());
            return Ok(None);
        }
        let change = match kind {
            1 => {
                let h = r.take(VALUES_CHUNK_HEADER)?;
                let ty = ValueType::from_code(h[1]).ok_or_else(|| bad("value type"))?;
                if hdr_ty != h[1] {
                    return Err(bad("header/chunk value type mismatch"));
                }
                let n = u32::from_le_bytes(h[4..8].try_into().expect("4 bytes")) as usize;
                let valid = if h[2] & VALID != 0 { n.div_ceil(8) } else { 0 };
                if !r.holds(n, 8 + ty.wire_width(), valid) || series == 0 {
                    return Err(bad("rows"));
                }
                self.ts.clear();
                extend_i64s(&mut self.ts, r.take(n * 8)?);
                if self.values.value_type() == ty {
                    self.values.clear();
                } else {
                    self.values = Column::empty(ty);
                }
                self.values.values.extend_wire(r.take(n * ty.wire_width())?);
                self.values.valid = if valid > 0 {
                    let mut v = Bitmap::default();
                    v.extend_from_wire(r.take(valid)?, n);
                    Some(v)
                } else {
                    None
                };
                FeedChange::Rows { origin, ts: &self.ts, values: &self.values }
            }
            2 => {
                if series == 0 {
                    return Err(bad("delete without a series"));
                }
                FeedChange::Delete { origin, start: r.i64()?, end: r.i64()? }
            }
            3 => FeedChange::Retention { limit_ms: r.i64()? },
            4 => FeedChange::Drop { end: r.i64()? },
            5 => FeedChange::End(Status::from_code(status)),
            8 => FeedChange::Position,
            _ => return Ok(None),
        };
        end(&r)?;
        let name = match series {
            0 => "",
            // the server names a series before its first event
            id => self.names.get(&id).map(String::as_str).ok_or_else(|| bad("a series without a name"))?,
        };
        let cursor = FeedCursor { feed_id, event, check, volume };
        let group_last = self.groups.last(volume, &change, group_last);
        Ok(Some(FeedEvent {
            cursor,
            group_last,
            commit_ms,
            series,
            name,
            series_flags: u32::from(flags),
            slot_flags,
            change,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// tsdbd sends a position in the middle of a large insert as one that completes a group (group_last == event).
    #[test]
    fn a_position_inside_a_group_does_not_complete_it() {
        let frame = |kind: u8, status: i32, volume: u32, event: u64, group_last: u64| {
            let mut b = vec![kind, 3, 0, 0];
            b.extend(volume.to_le_bytes());
            b.extend(0u32.to_le_bytes());
            b.extend(status.to_le_bytes());
            for v in [7, event, group_last, 0, 0] {
                b.extend(v.to_le_bytes());
            }
            if kind == 4 {
                b.extend(0i64.to_le_bytes());
            }
            b
        };
        let mut st = State::new();
        let mut complete = |kind, volume, event, group_last| {
            let ev = st.decode(&frame(kind, 0, volume, event, group_last)).unwrap().map(|e| e.completes_group());
            ev.expect("an event")
        };
        let (drop, end, pos) = (4, 5, 8);
        assert!(complete(pos, 0, 4, 4)); // nothing has come yet
        assert!(!complete(drop, 0, 5, 9));
        assert!(!complete(pos, 0, 5, 5));
        assert!(complete(pos, 1, 2, 2)); // another volume's
        assert!(!complete(end, 0, 6, 6)); // it ended before the group did
        assert!(complete(pos, 0, 9, 9)); // the rest of the group was left out by the selection
        assert!(complete(drop, 0, 10, 10));
        assert!(complete(pos, 0, 10, 10));
    }

    #[test]
    fn delete_without_series_is_rejected() {
        let mut b = vec![2u8, 2, 0, 0];
        b.extend(0u32.to_le_bytes()); // volume
        b.extend(0u32.to_le_bytes()); // check
        b.extend(0i32.to_le_bytes()); // status
        for v in [7u64, 1, 1, 0, 0] {
            b.extend(v.to_le_bytes()); // feed_id, event, group_last, commit_ms, series=0
        }
        b.extend(0i64.to_le_bytes()); // start
        b.extend(1000i64.to_le_bytes()); // end
        let mut st = State::new();
        assert!(st.decode(&b).is_err());
    }

    #[test]
    fn rows_header_chunk_type_mismatch_is_rejected() {
        let mut st = State::new();
        let mut name_frame = vec![6u8, 0, 0, 0];
        name_frame.extend(0u32.to_le_bytes());
        name_frame.extend(0u32.to_le_bytes());
        name_frame.extend(0i32.to_le_bytes());
        for v in [7u64, 0, 0, 0, 1] {
            name_frame.extend(v.to_le_bytes());
        }
        name_frame.extend_from_slice(b"s1");
        assert!(st.decode(&name_frame).unwrap().is_none());

        let mut b = vec![1u8, 0, 1, 0]; // header declares Float64 (1)
        b.extend(0u32.to_le_bytes());
        b.extend(0u32.to_le_bytes());
        b.extend(0i32.to_le_bytes());
        for v in [7u64, 1, 1, 0, 1] {
            b.extend(v.to_le_bytes());
        }
        b.extend_from_slice(&[0, 3, 0, 0]); // chunk declares Bool (3)
        b.extend(1u32.to_le_bytes()); // n = 1
        b.extend(1000i64.to_le_bytes());
        b.push(1);
        assert!(st.decode(&b).is_err());
    }
}
