// SPDX-License-Identifier: Apache-2.0
//! The change feed's types (docs/design-cdc.md), shared by [`Client::feed`](crate::Client::feed) and the embedded
//! `Db::feed`: the options of a subscription, the events and the position to go on from.

use std::collections::HashMap;

use crate::SeriesId;
use crate::auth::Selector;
use crate::error::{Error, Result, Status};
use crate::value::Column;

/// A position in one volume's change feed: every event of `volume` up to `event` is behind it.
///
/// Store all of it with what the events were applied to, best in the same transaction; [`to_bytes`](Self::to_bytes)
/// is a form that every client reads back.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FeedCursor {
    /// The history the numbers belong to; a position of another one ends in [`Status::FeedReset`].
    pub feed_id: u64,
    /// The last event behind the position.
    pub event: u64,
    /// The check of the record that holds `event` (0: none).
    pub check: u32,
    /// The volume.
    pub volume: u32,
}

impl FeedCursor {
    /// The 24 bytes of the position, little endian, the same in every client.
    pub fn to_bytes(self) -> [u8; 24] {
        let mut b = [0; 24];
        b[..8].copy_from_slice(&self.feed_id.to_le_bytes());
        b[8..16].copy_from_slice(&self.event.to_le_bytes());
        b[16..20].copy_from_slice(&self.check.to_le_bytes());
        b[20..].copy_from_slice(&self.volume.to_le_bytes());
        b
    }

    /// The position [`to_bytes`](Self::to_bytes) wrote.
    pub fn from_bytes(b: [u8; 24]) -> FeedCursor {
        let (w, h) =
            (|i: usize| b[i..i + 8].try_into().expect("8 bytes"), |i: usize| b[i..i + 4].try_into().expect("4 bytes"));
        FeedCursor {
            feed_id: u64::from_le_bytes(w(0)),
            event: u64::from_le_bytes(w(8)),
            check: u32::from_le_bytes(h(16)),
            volume: u32::from_le_bytes(h(20)),
        }
    }
}

/// What a change feed subscription reads and where it starts. The default: every series of every volume, from now on.
///
/// `ids`, `selectors` and `volumes` are `None` for "all of them". An empty list is refused
/// ([`Error::InvalidArgument`]): a program whose list came out empty did not ask for everything.
///
/// Where a volume without a cursor starts: without any cursor at now. When there are cursors of other volumes, at that
/// volume's oldest event, because whoever stored them has not seen it; if events of it were removed already, it ends
/// with [`Status::FeedGone`].
#[derive(Debug, Clone, Copy, Default)]
pub struct FeedOpts<'a> {
    /// The series wanted: any of these ids,
    pub ids: Option<&'a [SeriesId]>,
    /// or a name that one of these matches; with neither, every series (that the user may read).
    pub selectors: Option<&'a [Selector]>,
    /// The volumes to read; `None`: all of them, also those added later (from their oldest event).
    pub volumes: Option<&'a [u32]>,
    /// Where to go on, at most one position per volume. Empty when nothing is stored yet.
    pub cursors: &'a [FeedCursor],
    /// Every volume without a cursor starts at the oldest event still kept.
    pub from_oldest: bool,
    /// On a replicated cluster, allow streaming from an in-sync replica (`TSDB_FEED_REPLICA_OK`, Protocol 19).
    pub replica_ok: bool,
}

/// The ids, selectors and volumes of a subscription, an empty slice for "all of them", which is what an empty list
/// means to the engine and on the wire: so a list the caller gave must not be empty.
pub fn feed_lists<'a>(o: &FeedOpts<'a>) -> Result<(&'a [SeriesId], &'a [Selector], &'a [u32])> {
    fn list<'a, T>(l: Option<&'a [T]>, what: &str) -> Result<&'a [T]> {
        match l {
            Some([]) => Err(Error::InvalidArgument(format!("the list of {what} is empty (None is all of them)"))),
            l => Ok(l.unwrap_or(&[])),
        }
    }
    Ok((list(o.ids, "ids")?, list(o.selectors, "selectors")?, list(o.volumes, "volumes")?))
}

/// Which kind of write an event comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum FeedOrigin {
    /// A small insert, through the WAL.
    Wal,
    /// A large insert.
    Bulk,
    /// A replace: a delete of the range, then its new rows.
    Replace,
    /// A delete.
    Delete,
    /// A kind of a later version.
    Other(u8),
}

impl FeedOrigin {
    /// The origin of a `TSDB_FEED_ORIGIN_*` code.
    pub fn from_code(c: u8) -> FeedOrigin {
        match c {
            0 => FeedOrigin::Wal,
            1 => FeedOrigin::Bulk,
            2 => FeedOrigin::Replace,
            3 => FeedOrigin::Delete,
            c => FeedOrigin::Other(c),
        }
    }
}

/// What an event says happened.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub enum FeedChange<'a> {
    /// Rows of one series, as written: a time may repeat inside it ([`FeedEvent::series_flags`] says what that means).
    Rows {
        /// The write they come from.
        origin: FeedOrigin,
        /// The timestamps.
        ts: &'a [i64],
        /// The values, as many as timestamps.
        values: &'a Column,
    },
    /// `[start, end)` of the series was deleted.
    Delete {
        /// [`FeedOrigin::Replace`]: the new rows of the range follow.
        origin: FeedOrigin,
        /// The first time deleted.
        start: i64,
        /// The first time kept.
        end: i64,
    },
    /// A retention limit was set: the series', or the volume's default (series 0). 0 is no limit.
    Retention {
        /// The limit in ms.
        limit_ms: i64,
    },
    /// Partitions wholly before `end` were dropped, of every series of the volume.
    Drop {
        /// The time given to the drop.
        end: i64,
    },
    /// Nothing happened: everything the subscription takes up to [`FeedEvent::cursor`] has been delivered. Every
    /// volume's comes first of all, then about once a second those of the volumes that moved, also of one whose
    /// events the subscription leaves out. Store them too: a volume without a stored position can end with
    /// [`Status::FeedGone`] after a restart.
    Position,
    /// This volume's feed ended; the others go on. [`Status::FeedGone`]: events after the position were removed
    /// already. [`Status::FeedReset`]: the position belongs to another history. Both mean: copy the volume again.
    /// [`Status::Invalid`]: the volume has no change feed.
    End(Status),
}

/// One event of the change feed. It borrows the reader's buffers.
#[derive(Debug, Clone, Copy)]
pub struct FeedEvent<'a> {
    /// The position right behind this event (its volume is the event's). Do not store that of a
    /// [`FeedChange::End`]: it says nothing new, and a volume that could not be read at all has none (`feed_id` is 0,
    /// which is refused as a position to go on from).
    pub cursor: FeedCursor,
    /// The last event of the same large insert or replace; reached once `cursor.event >= group_last`. Events the
    /// subscription leaves out count, so compare a position with it, not an event. A [`FeedChange::Position`] or
    /// [`FeedChange::End`] in the middle of one has that of the events before it.
    pub group_last: u64,
    /// The server's clock when the write was logged, ms.
    pub commit_ms: i64,
    /// The series, 0 when the event is of no single one.
    pub series: SeriesId,
    /// Its name, "" when the event is of no single one.
    pub name: &'a str,
    /// Its flags, as [`Client::series_flags`](crate::Client::series_flags); 0 when the event is of no single one.
    ///
    /// They say how a copy applies rows. With [`SERIES_UNIQUE_TS`](crate::SERIES_UNIQUE_TS) a row replaces the one of
    /// its time, and applying an event twice changes nothing. Without it a time may hold several rows, so add them; the
    /// rows of a [`Counter`](crate::ValueType::Counter) series are deltas that add up. Those two must be applied once.
    pub series_flags: u32,
    /// Protocol 19 durable slot event flags (`FEED_END_SLOT_INVALID`, `FEED_END_SLOT_MISSING`, `FEED_EV_SLOT_RESYNCING`).
    pub slot_flags: u32,
    /// What happened.
    pub change: FeedChange<'a>,
}

impl FeedEvent<'_> {
    /// Whether a large insert or replace is complete with this event (small writes always are). A
    /// [`FeedChange::Position`] or [`FeedChange::End`] can come in the middle of one: then it is not.
    pub fn completes_group(&self) -> bool {
        self.cursor.event >= self.group_last
    }
}

/// The `group_last` of each volume's last write. A position can come in the middle of a large insert, and so can the end:
/// on the wire and from the engine they look like the last event of a group, which a reader that applies whole groups
/// would take for the end of that insert.
#[derive(Debug, Default)]
pub struct Groups(HashMap<u32, u64>);

impl Groups {
    /// The `group_last` for an event of `volume` that came with `group_last`.
    pub fn last(&mut self, volume: u32, change: &FeedChange<'_>, group_last: u64) -> u64 {
        if matches!(change, FeedChange::Position | FeedChange::End(_)) {
            return self.0.get(&volume).map_or(group_last, |g| group_last.max(*g));
        }
        self.0.insert(volume, group_last);
        group_last
    }
}

/// One volume's change feed (`tsdb_feed_info`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FeedInfo {
    /// The volume.
    pub volume: u32,
    /// Whether the feed is on.
    pub on: bool,
    /// The current history.
    pub feed_id: u64,
    /// Every event up to this one has been removed.
    pub floor_event: u64,
    /// The newest event on disk.
    pub last_event: u64,
    /// How long events are kept, seconds.
    pub retention_s: u32,
    /// Below this share of free disk space the oldest events go whatever their age.
    pub min_free_pct: u32,
    /// How many bytes are kept at most.
    pub max_bytes: u64,
    /// Log segments kept for the feed.
    pub retained_segments: u64,
    /// Their size.
    pub retained_bytes: u64,
}

/// Durable slot flag: reset an existing slot to current heads in RESYNCING state (`TSDB_FEED_SLOT_RESET`).
pub const FEED_SLOT_RESET: u32 = 1;
/// Durable slot flag: cover all current and future volumes (`TSDB_FEED_SLOT_ALL_VOLUMES`).
pub const FEED_SLOT_ALL_VOLUMES: u32 = 2;
/// Durable slot flag: start a new slot at each volume's oldest retained event (`TSDB_FEED_SLOT_FROM_OLDEST`).
pub const FEED_SLOT_FROM_OLDEST: u32 = 4;
/// Durable slot advance flag: transition RESYNCING -> ACTIVE (`TSDB_FEED_SLOT_RESYNCED`).
pub const FEED_SLOT_RESYNCED: u32 = 1;
/// Durable slot state: active (`TSDB_FEED_SLOT_ACTIVE`).
pub const FEED_SLOT_ACTIVE: u32 = 0;
/// Durable slot state: resyncing after reset (`TSDB_FEED_SLOT_RESYNCING`).
pub const FEED_SLOT_RESYNCING: u32 = 1;
/// Durable slot state: invalidated by cleaner cap (`TSDB_FEED_SLOT_INVALID`).
pub const FEED_SLOT_INVALID: u32 = 2;
/// Durable slot invalidation reason: none (`TSDB_FEED_SLOT_INV_NONE`).
pub const FEED_SLOT_INV_NONE: u32 = 0;
/// Durable slot invalidation reason: exceeded `max_age_s` (`TSDB_FEED_SLOT_INV_AGE`).
pub const FEED_SLOT_INV_AGE: u32 = 1;
/// Durable slot invalidation reason: exceeded `max_bytes` (`TSDB_FEED_SLOT_INV_BYTES`).
pub const FEED_SLOT_INV_BYTES: u32 = 2;
/// Durable slot invalidation reason: free-space pressure (`TSDB_FEED_SLOT_INV_FREE`).
pub const FEED_SLOT_INV_FREE: u32 = 3;
/// Durable slot event flag: volume's slot is invalidated (`TSDB_FEED_END_SLOT_INVALID`).
pub const FEED_END_SLOT_INVALID: u32 = 1;
/// Durable slot event flag: volume lacks the slot (`TSDB_FEED_END_SLOT_MISSING`).
pub const FEED_END_SLOT_MISSING: u32 = 2;
/// Durable slot event flag: slot is resyncing (`TSDB_FEED_EV_SLOT_RESYNCING`).
pub const FEED_EV_SLOT_RESYNCING: u32 = 4;

/// Specification for creating or resetting a durable change-feed slot.
#[derive(Debug, Clone, Default)]
pub struct FeedSlotSpec<'a> {
    /// Unique slot name (1..128 bytes).
    pub name: &'a str,
    /// Optional owner username (None or empty for default/none).
    pub owner: Option<&'a str>,
    /// Explicit volume numbers, or `None` for all volumes.
    pub volumes: Option<&'a [u32]>,
    /// Lag age cap in seconds (0: server default).
    pub max_age_s: i64,
    /// Retained bytes cap per volume (0: server default).
    pub max_bytes: u64,
}

/// Per-volume status of a durable change-feed slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FeedSlotVolInfo {
    /// Volume number.
    pub volume: u32,
    /// Slot state on this volume (`FEED_SLOT_ACTIVE`, `FEED_SLOT_RESYNCING`, `FEED_SLOT_INVALID`).
    pub state: u32,
    /// Invalidation reason (`FEED_SLOT_INV_*`).
    pub inv_reason: u32,
    /// Checksum of the slot's durable event record.
    pub check: u32,
    /// Volume feed history id.
    pub feed_id: u64,
    /// Durable event position.
    pub event: u64,
    /// Unread events behind head.
    pub lag_events: u64,
    /// Unread lag age in ms.
    pub lag_ms: u64,
    /// Retained WAL bytes held past base retention.
    pub held_bytes: u64,
}

/// Metadata and per-volume positions of a durable change-feed slot.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FeedSlotInfo {
    /// Slot name.
    pub name: String,
    /// Owner username (empty if none).
    pub owner: String,
    /// Monotonic slot id.
    pub slot_id: u64,
    /// Aggregate slot state (`FEED_SLOT_*`).
    pub state: u32,
    /// Slot flags (`FEED_SLOT_ALL_VOLUMES`).
    pub flags: u32,
    /// Invalidation reason (`FEED_SLOT_INV_*`).
    pub inv_reason: u32,
    /// Lag age cap in seconds.
    pub max_age_s: i64,
    /// Held bytes cap per volume.
    pub max_bytes: u64,
    /// Per-volume positions and lag/held metrics.
    pub volumes: Vec<FeedSlotVolInfo>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_bytes() {
        let c = FeedCursor { feed_id: 0x0102_0304_0506_0708, event: 9, check: 0xaabb_ccdd, volume: 3 };
        let b = c.to_bytes();
        // the same 24 bytes as C's tsdb_feed_cursor, and as the Python and Java clients
        assert_eq!(b, [8, 7, 6, 5, 4, 3, 2, 1, 9, 0, 0, 0, 0, 0, 0, 0, 0xdd, 0xcc, 0xbb, 0xaa, 3, 0, 0, 0]);
        assert_eq!(FeedCursor::from_bytes(b), c);
    }
}
