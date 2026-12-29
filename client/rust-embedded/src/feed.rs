// SPDX-License-Identifier: AGPL-3.0-only
//! The change feed of the embedded database (docs/design-cdc.md): turning it on, and reading it with the same events as
//! [`Client::feed`](tsdb_client::Client::feed).

use std::collections::HashMap;
use std::marker::PhantomData;
use std::time::{Duration, Instant};

use tsdb_client::__private::{Groups, feed_lists};
use tsdb_client::{FeedChange, FeedCursor, FeedEvent, FeedInfo, FeedOpts, FeedOrigin, Selector};

use super::*;

/// How often [`Db::feed`] looks at the positions, as tsdbd does (`FEED_POS_MS`).
const POSITIONS_EVERY: Duration = Duration::from_secs(1);

/// How much of the change feed [`Db::feed_enable`] keeps per volume; 0 is the engine's default of each.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FeedKeep {
    /// Seconds; default 86400.
    pub retention_s: u32,
    /// Bytes per volume; default 64 GiB.
    pub max_bytes: u64,
    /// Below this share of free disk space the oldest events go whatever their age; default 10.
    pub min_free_pct: u32,
}

/// An open reader of the change feed ([`Db::feed_open`]). One thread uses it at a time; it cannot outlive its [`Db`].
pub struct Feed<'db> {
    f: NonNull<sys::tsdb_feed>,
    values: Column,
    name: String,
    groups: Groups,
    _db: PhantomData<&'db Db>,
}

// a reader is not tied to the thread that opened it (tsdb.h: used by one thread at a time, which &mut self gives)
unsafe impl Send for Feed<'_> {}

impl fmt::Debug for Feed<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Feed").finish_non_exhaustive()
    }
}

impl Drop for Feed<'_> {
    fn drop(&mut self) {
        unsafe { sys::tsdb_feed_close(self.f.as_ptr()) };
    }
}

fn millis(d: Duration) -> c_int {
    c_int::try_from(d.as_millis()).unwrap_or(c_int::MAX)
}

fn cursor(c: &sys::tsdb_feed_cursor) -> FeedCursor {
    FeedCursor { feed_id: c.feed_id, event: c.event, check: c.check, volume: c.volume }
}

impl Feed<'_> {
    /// The next event, or `None` when none came within `timeout`. A volume that ends says so with
    /// [`FeedChange::End`]; the others go on.
    ///
    /// # Errors
    ///
    /// After the last volume's end, the status it ended with.
    pub fn next(&mut self, timeout: Duration) -> Result<Option<FeedEvent<'_>>> {
        // the pointers of the event hold until the next call, which needs this borrow to have ended
        let mut ev = unsafe { std::mem::zeroed::<sys::tsdb_feed_event>() };
        match unsafe { sys::tsdb_feed_next(self.f.as_ptr(), millis(timeout), &mut ev) } {
            0 => {}
            rc if Status::from_code(rc) == Status::Stopped => return Ok(None),
            rc => return Err(Error::Server(Status::from_code(rc))),
        }
        self.name.clear();
        if !ev.name.is_null() {
            self.name.push_str(&unsafe { CStr::from_ptr(ev.name) }.to_string_lossy());
        }
        let origin = FeedOrigin::from_code(ev.origin as u8);
        let change = match ev.kind {
            sys::TSDB_FEED_ROWS => {
                let chunk = unsafe { ChunkRef::from_c(&ev.values, ev.n) }
                    .ok_or_else(|| Error::Protocol(format!("value type {}", ev.values.type_)))?;
                if self.values.value_type() == chunk.value_type() {
                    self.values.clear();
                } else {
                    self.values = Column::empty(chunk.value_type());
                }
                chunk.append_to(&mut self.values);
                FeedChange::Rows { origin, ts: unsafe { slice(ev.ts, ev.n) }, values: &self.values }
            }
            sys::TSDB_FEED_DELETE => FeedChange::Delete { origin, start: ev.start, end: ev.end },
            sys::TSDB_FEED_RETENTION => FeedChange::Retention { limit_ms: ev.limit_ms },
            sys::TSDB_FEED_DROP => FeedChange::Drop { end: ev.end },
            sys::TSDB_FEED_END => FeedChange::End(Status::from_code(ev.status)),
            k => return Err(Error::Protocol(format!("feed event of kind {k}"))),
        };
        Ok(Some(FeedEvent {
            cursor: FeedCursor { feed_id: ev.feed_id, event: ev.event, check: ev.check, volume: ev.volume },
            group_last: self.groups.last(ev.volume, &change, ev.group_last),
            commit_ms: ev.commit_ms,
            series: ev.series,
            name: &self.name,
            series_flags: ev.series_flags,
            slot_flags: ev.reserved,
            change,
        }))
    }

    /// The positions behind everything [`next`](Feed::next) has returned, one per volume that has not ended, from
    /// [`feed_open`](Db::feed_open) on. They also move past the events the selection left out. Store those of every
    /// volume now and then, also of the quiet ones: a volume without a stored position can end with
    /// [`Status::FeedGone`] after a restart.
    pub fn positions(&mut self) -> Vec<FeedCursor> {
        let mut cur = vec![sys::tsdb_feed_cursor::default(); 16];
        loop {
            let n = unsafe { sys::tsdb_feed_position(self.f.as_ptr(), cur.as_mut_ptr(), cur.len()) };
            if n < cur.len() {
                return cur[..n].iter().map(cursor).collect();
            }
            let more = cur.len() * 4;
            cur.resize(more, sys::tsdb_feed_cursor::default());
        }
    }
}

impl Db {
    /// Turns the change feed on for the database, for good: the log of every write is kept as long as `keep` says, and
    /// a release without the feed no longer opens the database. Calling it again changes the limits.
    ///
    /// # Errors
    ///
    /// [`Status::Invalid`] with `wal_sync_ms: -1` and on a read-only handle.
    pub fn feed_enable(&self, keep: FeedKeep) -> Result<()> {
        let o = sys::tsdb_feed_options {
            retention_s: keep.retention_s,
            max_bytes: keep.max_bytes,
            min_free_pct: keep.min_free_pct,
        };
        check(unsafe { sys::tsdb_feed_enable(self.p(), &o) })
    }

    /// Turns the change feed off and deletes what it kept.
    pub fn feed_disable(&self) -> Result<()> {
        check(unsafe { sys::tsdb_feed_disable(self.p()) })
    }

    /// The change feed of every volume, as [`Client::feed_info`](tsdb_client::Client::feed_info).
    pub fn feed_info(&self) -> Result<Vec<FeedInfo>> {
        let nv = unsafe { sys::tsdb_volume_count(self.p()) };
        (0..nv)
            .map(|volume| {
                let mut i = sys::tsdb_feed_info::default();
                check(unsafe { sys::tsdb_feed_info_get(self.p(), volume, &mut i) })?;
                Ok(FeedInfo {
                    volume,
                    on: i.on != 0,
                    feed_id: i.feed_id,
                    floor_event: i.floor_event,
                    last_event: i.last_event,
                    retention_s: i.retention_s,
                    min_free_pct: i.min_free_pct,
                    max_bytes: i.max_bytes,
                    retained_segments: i.retained_segments,
                    retained_bytes: i.retained_bytes,
                })
            })
            .collect()
    }

    /// Opens a reader of the change feed, to be asked with [`Feed::next`]. A position that cannot be served shows at
    /// the first `next`, not here.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] for an empty list of ids, selectors or volumes, [`Status::NotFound`] for an unknown
    /// volume, [`Status::Invalid`] for a cursor of a volume that is not read.
    ///
    /// ```no_run
    /// # use std::time::Duration;
    /// # use tsdb_client::{FeedChange, FeedOpts};
    /// # use tsdb_embedded::{Db, FeedKeep, Options};
    /// let db = Db::open("/tmp/plant", &Options::default())?;
    /// db.feed_enable(FeedKeep::default())?;
    /// let mut feed = db.feed_open(&FeedOpts { from_oldest: true, ..FeedOpts::default() })?;
    /// while let Some(ev) = feed.next(Duration::from_secs(1))? {
    ///     if let FeedChange::Rows { ts, .. } = ev.change {
    ///         println!("{} {} rows", ev.name, ts.len());
    ///     }
    /// }
    /// # Ok::<(), tsdb_client::Error>(())
    /// ```
    pub fn feed_open(&self, opts: &FeedOpts<'_>) -> Result<Feed<'_>> {
        let (ids, wanted, volumes) = feed_lists(opts)?;
        let mut patterns = Vec::with_capacity(wanted.len());
        for s in wanted {
            let kind = match s {
                Selector::All => sys::TSDB_FEED_SEL_ALL,
                Selector::Prefix(_) => sys::TSDB_FEED_SEL_PREFIX,
                Selector::Name(_) => sys::TSDB_FEED_SEL_NAME,
                Selector::Glob(_) => sys::TSDB_FEED_SEL_GLOB,
                _ => return Err(Error::InvalidArgument(format!("selector {s} is of an unknown kind"))),
            };
            let text =
                CString::new(s.text()).map_err(|_| Error::InvalidArgument("a selector contains a NUL byte".into()))?;
            patterns.push((kind, text));
        }
        let selectors: Vec<_> =
            patterns.iter().map(|(kind, t)| sys::tsdb_feed_selector { kind: *kind, pattern: t.as_ptr() }).collect();
        let cursors: Vec<_> = opts
            .cursors
            .iter()
            .map(|c| sys::tsdb_feed_cursor { feed_id: c.feed_id, event: c.event, check: c.check, volume: c.volume })
            .collect();
        let o = sys::tsdb_feed_opts {
            ids: ids.as_ptr(),
            nids: ids.len(),
            selectors: selectors.as_ptr(),
            nselectors: selectors.len(),
            volumes: if volumes.is_empty() { ptr::null() } else { volumes.as_ptr() },
            nvolumes: volumes.len(),
            cursors: cursors.as_ptr(),
            ncursors: cursors.len(),
            flags: (if opts.from_oldest { sys::TSDB_FEED_FROM_OLDEST } else { 0 })
                | (if opts.replica_ok { sys::TSDB_FEED_REPLICA_OK } else { 0 }),
            accept: None,
            accept_ctx: ptr::null_mut(),
        };
        let mut f = ptr::null_mut();
        check(unsafe { sys::tsdb_feed_open(self.p(), &o, &mut f) })?;
        let f = NonNull::new(f).ok_or_else(|| Error::Protocol("no reader of the change feed".into()))?;
        Ok(Feed {
            f,
            values: Column::empty(ValueType::Float32),
            name: String::new(),
            groups: Groups::default(),
            _db: PhantomData,
        })
    }

    /// Opens a change feed reader resuming from durable slot `slot` (F4).
    pub fn feed_open_slot(&self, slot: &str, opts: &FeedOpts<'_>) -> Result<Feed<'_>> {
        let cname = CString::new(slot).map_err(|_| Error::InvalidArgument("slot name contains NUL".into()))?;
        let (ids, sel_list, volumes) = feed_lists(opts)?;
        let mut patterns = Vec::with_capacity(sel_list.len());
        for s in sel_list {
            let kind = match s {
                Selector::All => sys::TSDB_FEED_SEL_ALL,
                Selector::Prefix(_) => sys::TSDB_FEED_SEL_PREFIX,
                Selector::Name(_) => sys::TSDB_FEED_SEL_NAME,
                Selector::Glob(_) => sys::TSDB_FEED_SEL_GLOB,
                _ => return Err(Error::InvalidArgument(format!("selector {s} is of an unknown kind"))),
            };
            let text =
                CString::new(s.text()).map_err(|_| Error::InvalidArgument("a selector contains a NUL byte".into()))?;
            patterns.push((kind, text));
        }
        let selectors: Vec<_> =
            patterns.iter().map(|(kind, t)| sys::tsdb_feed_selector { kind: *kind, pattern: t.as_ptr() }).collect();
        let cursors: Vec<_> = opts
            .cursors
            .iter()
            .map(|c| sys::tsdb_feed_cursor { feed_id: c.feed_id, event: c.event, check: c.check, volume: c.volume })
            .collect();
        let o = sys::tsdb_feed_opts {
            ids: ids.as_ptr(),
            nids: ids.len(),
            selectors: selectors.as_ptr(),
            nselectors: selectors.len(),
            volumes: if volumes.is_empty() { ptr::null() } else { volumes.as_ptr() },
            nvolumes: volumes.len(),
            cursors: cursors.as_ptr(),
            ncursors: cursors.len(),
            flags: (if opts.from_oldest { sys::TSDB_FEED_FROM_OLDEST } else { 0 })
                | (if opts.replica_ok { sys::TSDB_FEED_REPLICA_OK } else { 0 }),
            accept: None,
            accept_ctx: ptr::null_mut(),
        };
        let mut f = ptr::null_mut();
        check(unsafe { sys::tsdb_feed_open_slot(self.p(), cname.as_ptr(), &o, &mut f) })?;
        let f = NonNull::new(f).ok_or_else(|| Error::Protocol("no reader of the change feed".into()))?;
        Ok(Feed {
            f,
            values: Column::empty(ValueType::Float32),
            name: String::new(),
            groups: Groups::default(),
            _db: PhantomData,
        })
    }

    /// Creates (or resets with `FEED_SLOT_RESET`) a durable change-feed slot (F4).
    pub fn feed_slot_create(
        &self,
        spec: &tsdb_client::FeedSlotSpec<'_>,
        mut flags: u32,
    ) -> Result<Vec<FeedCursor>> {
        let cname = CString::new(spec.name).map_err(|_| Error::InvalidArgument("slot name contains NUL".into()))?;
        let cowner = match spec.owner {
            Some(o) if !o.is_empty() => {
                Some(CString::new(o).map_err(|_| Error::InvalidArgument("owner contains NUL".into()))?)
            }
            _ => None,
        };
        let vols = match spec.volumes {
            Some([]) if (flags & (tsdb_client::FEED_SLOT_ALL_VOLUMES | tsdb_client::FEED_SLOT_RESET)) == 0 => {
                return Err(Error::InvalidArgument("volumes list must not be empty (None is all volumes)".into()));
            }
            Some(v) => v,
            None => {
                flags |= tsdb_client::FEED_SLOT_ALL_VOLUMES;
                &[]
            }
        };
        let cspec = sys::tsdb_feed_slot_spec {
            name: cname.as_ptr(),
            owner: cowner.as_ref().map_or(ptr::null(), |s| s.as_ptr()),
            volumes: if vols.is_empty() { ptr::null() } else { vols.as_ptr() },
            nvolumes: vols.len(),
            max_age_s: spec.max_age_s,
            max_bytes: spec.max_bytes,
        };
        let nvol = unsafe { sys::tsdb_volume_count(self.p()) } as usize;
        let mut buf = vec![sys::tsdb_feed_cursor::default(); nvol.max(1)];
        let mut nout = 0usize;
        check(unsafe { sys::tsdb_feed_slot_create(self.p(), &cspec, flags, buf.as_mut_ptr(), buf.len(), &mut nout) })?;
        buf.truncate(nout.min(buf.len()));
        Ok(buf.iter().map(cursor).collect())
    }

    /// Advances durable change-feed slot `name` on the given cursors (F4).
    pub fn feed_slot_advance(&self, name: &str, cursors: &[FeedCursor], flags: u32) -> Result<()> {
        let cname = CString::new(name).map_err(|_| Error::InvalidArgument("slot name contains NUL".into()))?;
        let raw: Vec<_> = cursors
            .iter()
            .map(|c| sys::tsdb_feed_cursor { feed_id: c.feed_id, event: c.event, check: c.check, volume: c.volume })
            .collect();
        check(unsafe { sys::tsdb_feed_slot_advance(self.p(), cname.as_ptr(), raw.as_ptr(), raw.len(), flags) })
    }

    /// Drops durable change-feed slot `name` (F4).
    pub fn feed_slot_drop(&self, name: &str) -> Result<()> {
        let cname = CString::new(name).map_err(|_| Error::InvalidArgument("slot name contains NUL".into()))?;
        check(unsafe { sys::tsdb_feed_slot_drop(self.p(), cname.as_ptr()) })
    }

    /// Lists all durable change-feed slots (F4).
    pub fn feed_slot_list(&self) -> Result<Vec<tsdb_client::FeedSlotInfo>> {
        let mut ptr_list: *mut sys::tsdb_feed_slot_info = ptr::null_mut();
        let mut n = 0usize;
        check(unsafe { sys::tsdb_feed_slot_list(self.p(), &mut ptr_list, &mut n) })?;
        let mut out = Vec::with_capacity(n);
        if !ptr_list.is_null() && n > 0 {
            let items = unsafe { std::slice::from_raw_parts(ptr_list, n) };
            for it in items {
                let name = unsafe { std::ffi::CStr::from_ptr(it.name.as_ptr()) }.to_string_lossy().into_owned();
                let owner = unsafe { std::ffi::CStr::from_ptr(it.owner.as_ptr()) }.to_string_lossy().into_owned();
                let mut volumes = Vec::with_capacity(it.nvols);
                if !it.vols.is_null() && it.nvols > 0 {
                    let vs = unsafe { std::slice::from_raw_parts(it.vols, it.nvols) };
                    for v in vs {
                        volumes.push(tsdb_client::FeedSlotVolInfo {
                            volume: v.volume,
                            state: v.state,
                            inv_reason: v.inv_reason,
                            check: v.check,
                            feed_id: v.feed_id,
                            event: v.event,
                            lag_events: v.lag_events,
                            lag_ms: v.lag_ms,
                            held_bytes: v.held_bytes,
                        });
                    }
                }
                out.push(tsdb_client::FeedSlotInfo {
                    name,
                    owner,
                    slot_id: it.slot_id,
                    state: it.state,
                    flags: it.flags,
                    inv_reason: it.inv_reason,
                    max_age_s: it.max_age_s,
                    max_bytes: it.max_bytes,
                    volumes,
                });
            }
            unsafe { sys::tsdb_feed_slot_list_free(ptr_list, n) };
        }
        Ok(out)
    }

    /// Follows the change feed resuming from durable slot `slot` with a callback (F4).
    pub fn feed_slot<F>(&self, slot: &str, opts: &FeedOpts<'_>, mut f: F) -> Result<()>
    where
        F: FnMut(&FeedEvent<'_>) -> ControlFlow<()>,
    {
        let mut feed = self.feed_open_slot(slot, opts)?;
        let mut told: HashMap<u32, FeedCursor> = HashMap::new();
        let mut quiet = true;
        loop {
            for cursor in feed.positions() {
                if told.insert(cursor.volume, cursor) == Some(cursor) && !quiet {
                    continue;
                }
                let slot_flags = unsafe { sys::tsdb_feed_volume_flags(feed.f.as_ptr(), cursor.volume) };
                let ev = FeedEvent {
                    cursor,
                    group_last: feed.groups.last(cursor.volume, &FeedChange::Position, cursor.event),
                    commit_ms: 0,
                    series: 0,
                    name: "",
                    series_flags: 0,
                    slot_flags,
                    change: FeedChange::Position,
                };
                if f(&ev).is_break() {
                    return Ok(());
                }
            }
            quiet = true;
            let due = Instant::now() + POSITIONS_EVERY;
            while let Some(ev) = feed.next(due.saturating_duration_since(Instant::now()))? {
                quiet = false;
                if f(&ev).is_break() {
                    return Ok(());
                }
                if Instant::now() >= due {
                    break;
                }
            }
        }
    }

    /// Follows the change feed with a callback, as [`Client::feed`](tsdb_client::Client::feed): the same events, with
    /// a [`FeedChange::Position`] per volume first of all, and then about once a second for each volume that moved, also
    /// while events keep coming. When nothing came for that second, every volume's comes, so `f` is called at least
    /// about once a second and can stop a quiet feed.
    ///
    /// # Errors
    ///
    /// Those of [`feed_open`](Db::feed_open), and the status of the last volume's [`FeedChange::End`] once every volume
    /// ended.
    pub fn feed<F>(&self, opts: &FeedOpts<'_>, mut f: F) -> Result<()>
    where
        F: FnMut(&FeedEvent<'_>) -> ControlFlow<()>,
    {
        let mut feed = self.feed_open(opts)?;
        let mut told: HashMap<u32, FeedCursor> = HashMap::new();
        let mut quiet = true;
        loop {
            // by the clock and not only when nothing comes: a volume whose events are all left out, beside a busy one,
            // would never be heard of, and the reader would have no position of it to go on from
            for cursor in feed.positions() {
                if told.insert(cursor.volume, cursor) == Some(cursor) && !quiet {
                    continue;
                }
                let slot_flags = unsafe { sys::tsdb_feed_volume_flags(feed.f.as_ptr(), cursor.volume) };
                let ev = FeedEvent {
                    cursor,
                    group_last: feed.groups.last(cursor.volume, &FeedChange::Position, cursor.event),
                    commit_ms: 0,
                    series: 0,
                    name: "",
                    series_flags: 0,
                    slot_flags,
                    change: FeedChange::Position,
                };
                if f(&ev).is_break() {
                    return Ok(());
                }
            }
            quiet = true;
            let due = Instant::now() + POSITIONS_EVERY;
            while let Some(ev) = feed.next(due.saturating_duration_since(Instant::now()))? {
                quiet = false;
                if f(&ev).is_break() {
                    return Ok(());
                }
                if Instant::now() >= due {
                    break;
                }
            }
        }
    }
}
