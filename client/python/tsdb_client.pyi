# SPDX-License-Identifier: Apache-2.0
"""Client for tsdbd, the TCP server of the tsdb time series database.

Connect with Client, create series, insert rows and read them back, raw
or aggregated into buckets. Timestamps are int milliseconds since
1970-01-01 UTC. Time ranges are [start, end): start is included, end is
not, and None means no limit.

Example:
    >>> from tsdb_client import Client
    >>> with Client("127.0.0.1", 7070) as c:
    ...     s = c.series("pump7.flow")
    ...     c.insert_series(s, [1_700_000_000_000], [4.5])
    ...     c.query_raw(s, numpy=False)
    ([1700000000000], [4.5])

Errors are raised as TsdbError; its code is one of the ERR_* numbers.
"""

import os
import pathlib
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta
from types import TracebackType
from typing import Any, Literal, TypedDict, final, overload
from zoneinfo import ZoneInfo

from typing_extensions import Buffer

DEFAULT_PORT: int
"""The port tsdbd listens on by default (7070)."""
PROTOCOL_VERSION: int
"""The protocol version this client speaks."""
SERIES_UNIQUE_TS: int
"""Series creation flag: enforce unique timestamps (last-write-wins)."""
LOSSY_RULE_EXISTING: int
"""Rule flag: also apply the rule to existing matching series."""
LOSSY_RULE_ALL_VOLUMES: int
"""Rule volume sentinel: add or list rules across all volumes."""
LOSSY_F_ABS: int
"""Lossy error-bound flag: range includes an absolute-error lossy mode."""
LOSSY_F_REL: int
"""Lossy error-bound flag: range includes a relative-error (mantissa) lossy mode."""
LOSSY_F_DEADBAND: int
"""Lossy error-bound flag: answer span includes a declared deadband filter."""
LOSSY_F_SWINGDOOR: int
"""Lossy error-bound flag: answer span includes a declared swinging door filter."""
LOSSY_F_SUMMARY: int
"""Lossy error-bound flag: answer read canonical or physical GT_SUMMARY data."""
LOSSY_F_SUMMARY_APPROX: int
"""Lossy error-bound flag: approximate counted a summary interval whole."""
SUMMARY_MIN_HORIZON_MS: int
"""Minimum age-based summary horizon in ms (3 days)."""
SUMMARY_MIN_INTERVAL_MS: int
"""Minimum summary bucket interval in ms (1 minute)."""
SUMMARY_MAX_INTERVAL_MS: int
"""Maximum summary bucket interval in ms (1 day UTC)."""
LOSSY_TS_NOW: int
"""Sentinel timestamp for set_lossy meaning effective from now (or past newest row if finer)."""
LOSSY_TS_ALL: int
"""Sentinel timestamp for create_lossy_series meaning effective for all timestamps."""
WRITE_EXACT: int
"""Write flag bypassing lossy rounding on insert/replace."""
DEFAULT_COMPRESSION: int
"""The zstd level a new client compresses inserts with (-1)."""
WHY_LOST: int
"""An UNAVAILABLE entry's reason: settled data of a cluster volume whose holders were declared destroyed. It will not come back, so it is never retried."""
WHY_TOO_MANY_PARTS: int
"""An UNAVAILABLE entry's reason: a partition reached the per-partition part-count cap. Definitely not applied; retried like any UNAVAILABLE until merges reduce it."""
ERR_IO: int
ERR_NOMEM: int
ERR_CORRUPT: int
ERR_INVALID: int
ERR_LOCKED: int
ERR_NOTFOUND: int
ERR_TOO_MANY_BUCKETS: int
ERR_STOPPED: int
ERR_READONLY: int
ERR_MOVED: int
"""Another node owns the volume (-10): the request was not applied."""
ERR_UNAVAILABLE: int
"""The volume's storage is unavailable (-11): the request was not applied."""
ERR_PARTIAL: int
"""A request over several volumes was applied for some only (-12)."""
ERR_DROPPED: int
"""The rows are below the volume's drop watermark (-13): never applied."""
ERR_DENIED: int
"""The user may not do this (no grant covers the series, or not its admin)."""
ERR_AUTH: int
"""The login failed or is required (an unknown user and a wrong password look alike)."""
ERR_FEED_GONE: int
"""The change feed no longer keeps what follows the position (-18): copy the volume again."""
ERR_FEED_RESET: int
"""The position belongs to another history of the change feed (-19): copy the volume again."""
ERR_SUMMARIZED: int
"""Below the series' summary horizon (-20): never applied, never resend (final)."""
RIGHT_READ: int
"""Reading the series' rows, aggregates and metadata (1)."""
RIGHT_INSERT: int
"""Inserting rows (2)."""
RIGHT_DELETE: int
"""Deleting and replacing rows (4)."""
RIGHT_ADMIN: int
"""Managing users and grants inside the selector (8)."""
RIGHT_RETENTION: int
"""Setting retention limits on series matched by the selector (16)."""
RIGHT_CREATE: int
"""Creating new timeseries matched by the selector (32)."""
RIGHT_WRITE: int
"""RIGHT_INSERT | RIGHT_DELETE (6)."""
SCRAM_ITERATIONS: int
"""The PBKDF2 iterations of a new verifier when none are given (4096)."""
PASSWORD_MAX: int
"""The longest password in bytes (1023); a password is at least 1 byte, without NUL, in every client and the CLI."""
VALUE_TYPES: list[str]
"""The value types: ["float32", "float64", "int64", "bool", "state"]."""

_Order = Literal["asc", "desc"]
_Unit = Literal["second", "minute", "hour", "day", "week", "month", "quarter", "year"]
_TwaMethod = Literal["step", "linear"]
_ResampleMethod = Literal["previous", "nearest", "linear", "pchip", "akima"]
# A filter on the value: (min, max), both inclusive and None for no bound, or one value to equal. ints compare as
# int64, exact beyond 2**53, where -2**63 and 2**63 - 1 as ends are no bound either; a float makes it a comparison
# of doubles.
_ValueFilter = tuple[float | None, float | None] | float
# Columns: a numpy array or array.array of the right element type (copied
# without iterating), or any sequence of numbers.
_Timestamps = Buffer | Sequence[int]
_Values = Buffer | Sequence[float]
# Series ids are ints of 64 bits, handed out by the database: the volume in the high half, the series' index
# in the volume in the low half, so every id is at least 2**32 (an id cut to 32 bits is refused). They are not
# dense: look them up by name or list them with Db.series_ids(). An id column is a uint64 or int64 array (a
# negative id raises ValueError) or a sequence of ints; a 32-bit array (uint32, int32) raises TypeError, since it
# cannot hold an id.
_SeriesIds = Buffer | Sequence[int]
_ValueType = Literal["float32", "float64", "int64", "bool", "state", "counter"]
# Typed values: a numpy array or masked array (masked = null), a buffer, or a
# sequence with None for nulls.
_TypedValues = Buffer | Sequence[float | int | bool | None]
_TimeZone = str | ZoneInfo
_Timestamp = int | datetime
_Duration = int | timedelta

class TsdbError(Exception):
    """An error from tsdbd or the client; `code` is the TSDB_ERR_* number (negative)."""

    code: int
    """The TSDB_ERR_* number (negative), such as ERR_NOTFOUND."""

    index: int | None
    """For an error of a batch call (*_many), the failing entry's position in
    the batch: the lowest one that failed; every entry below it ran and
    succeeded. For a series of a multi-series call (query_*_multi), that
    series' position in the list. None for other calls."""

    result: Many | None
    """For a series of a multi-series call that failed with errors="raise",
    the whole answer (the other series' results and statuses). None for
    other calls."""

class TsdbUnavailable(TsdbError):
    """A volume's storage is unavailable (code ERR_UNAVAILABLE): the request was not applied. The client already retried within its budget (`retry`); `retry_after` (seconds), `entries` (one dict per refused volume: volume, reason, epoch, since_ms, retry_after, outage_id) and `has_body` say what the server sent."""

    has_body: bool
    """False: the server sent no body (or a malformed one); only the code is known."""
    retry_after: float
    """The longest wait the server asked for, in seconds (0 without a body)."""
    entries: list[dict[str, Any]]
    """One dict per refused volume."""

class TsdbMoved(TsdbError):
    """Another node owns the volume (code ERR_MOVED): the request was not applied. `moved` lists dicts of volume, epoch, node_id and addr."""

    moved: list[dict[str, Any]]
    """One dict per volume: volume, epoch, node_id, addr ("" when the reply names none)."""

class TsdbPartial(TsdbError):
    """A request over several volumes was applied for some only (code ERR_PARTIAL): `volumes` lists (volume, status), `rows` the row count and `not_applied` the indexes of the rows that were not applied."""

    volumes: list[tuple[int, int]]
    rows: int
    not_applied: list[int]

class TsdbDropped(TsdbError):
    """The rows are below the volume's drop watermark (code ERR_DROPPED): never applied, never to be sent again. `volume` and `before_ms` say where the watermark is."""

    volume: int
    before_ms: int

def strerror(code: int) -> str:
    """Returns the text for a TSDB_ERR_* code, such as ERR_NOTFOUND."""

def calendar_bounds(timezone: _TimeZone, unit: _Unit, start: int, end: int, count: int = 1) -> list[int]:
    """Returns the UTC times at which local calendar periods begin.

    These are the bucket starts query_group() uses for a time zone, and what
    query_bounds() takes. The result is the same as the C client's
    tsdb_calendar_bounds.

    Args:
        timezone: "UTC", a fixed offset such as "+02:00" or "-0530", an IANA
            name such as "Europe/Oslo" (read from /usr/share/zoneinfo, or
            $TZDIR), or a zoneinfo.ZoneInfo.
        unit: "second", "minute", "hour", "day", "week", "month", "quarter"
            or "year". Days and longer follow the local calendar; seconds to
            hours have a fixed length, aligned in the zone's standard time.
        start: Start of the range, ms since the epoch.
        end: End of the range (not included), ms since the epoch.
        count: Units per period, counted from 1970 in local time (0 counts
            as 1).

    Returns:
        The start (ms, UTC) of every period that overlaps [start, end),
        strictly increasing. A local midnight that happens twice begins its
        day the first time; one that is skipped begins it when the clock
        jumps.

    Raises:
        TsdbError: ERR_INVALID for an unknown time zone or more than 64 Mi
            periods.
        ValueError: Unknown unit.
    """

@final
class Bucket:
    """One aggregate bucket, as returned by query_agg, query_group and query_bounds.

    Aggregates skip nulls. Buckets without rows are not returned; a bucket
    whose rows are all null is returned with count 0. Two buckets are equal
    when all their fields are (floats compared bit for bit).
    """

    @property
    def start(self) -> int:
        """Start of the bucket, ms since the epoch (UTC). For a single bucket
        over the whole range, the start of the range.
        """
    @property
    def count(self) -> int:
        """Number of known (not null) values in the bucket."""
    @property
    def sum(self) -> float:
        """Sum of the values, as a float. A NaN sum, min or max is always the quiet NaN
        0x7ff8000000000000, whatever NaNs were stored, so results compare bit for bit."""
    @property
    def min(self) -> float:
        """Smallest value (NaN if there is none)."""
    @property
    def max(self) -> float:
        """Largest value (NaN if there is none)."""
    @property
    def isum(self) -> int:
        """Exact sum for int64 and bool series (true counts 1); saturates at the
        int64 limits.
        """
    @property
    def imin(self) -> int:
        """Exact smallest value for int64 and bool series."""
    @property
    def imax(self) -> int:
        """Exact largest value for int64 and bool series."""
    @property
    def avg(self) -> float:
        """The mean, sum / count (0 for an empty bucket)."""
    @property
    def range(self) -> float:
        """max - min (spread queries only; AttributeError otherwise)."""
    @property
    def var_pop(self) -> float:
        """Population variance (spread queries only). NaN when count is 0."""
    @property
    def var_samp(self) -> float:
        """Sample variance (spread queries only). NaN when count is below 2."""
    @property
    def stddev_pop(self) -> float:
        """Population standard deviation (spread queries only)."""
    @property
    def stddev_samp(self) -> float:
        """Sample standard deviation (spread queries only)."""
    @property
    def first_ts(self) -> int:
        """Time of the first known value, ms (first and last queries only; AttributeError otherwise)."""
    @property
    def last_ts(self) -> int:
        """Time of the last known value, ms (first and last queries only)."""
    @property
    def first(self) -> float:
        """The first known value (first and last queries only). NaN when count is 0 and for a state series."""
    @property
    def last(self) -> float:
        """The last known value (first and last queries only). NaN when count is 0 and for a state series."""
    @property
    def ifirst(self) -> int:
        """The first known value, exact, of an int64, counter or bool series; a state's code."""
    @property
    def ilast(self) -> int:
        """The last known value, exact, of an int64, counter or bool series; a state's code."""
    @property
    def delta(self) -> float:
        """last - first: the change within the bucket (first and last queries only)."""
    @property
    def exact_delta(self) -> int:
        """ilast - ifirst, exact, for int64 and counter series (a Python int, so it cannot overflow)."""
    @property
    def window_start(self) -> datetime | None:
        """Bucket start as a UTC ``datetime.datetime``, or ``None`` when outside Python's representable year range (e.g. unbounded single bucket)."""
    @property
    def average(self) -> float:
        """Readable alias for ``avg`` (mean value, 0.0 when empty)."""
    @property
    def sample_count(self) -> int:
        """Readable alias for ``count`` (number of known non-null values)."""
    @property
    def exact_sum(self) -> int:
        """Readable alias for ``isum``."""
    @property
    def exact_min(self) -> int:
        """Readable alias for ``imin``."""
    @property
    def exact_max(self) -> int:
        """Readable alias for ``imax``."""
    @property
    def population_variance(self) -> float:
        """Readable alias for ``var_pop`` (spread queries only)."""
    @property
    def sample_variance(self) -> float:
        """Readable alias for ``var_samp`` (spread queries only)."""
    @property
    def population_std_dev(self) -> float:
        """Readable alias for ``stddev_pop`` (spread queries only)."""
    @property
    def sample_std_dev(self) -> float:
        """Readable alias for ``stddev_samp`` (spread queries only)."""

@final
class Buckets(Sequence[Bucket]):
    """The buckets of an aggregate query, a column per field.

    It is a sequence of Bucket (a collections.abc.Sequence: len(), indexing,
    slicing, iteration, index(), count(), + and == with a list of Bucket), so
    code written for the list it replaces keeps working. Each field is also a
    column over all buckets, a numpy array (a list without numpy): start, sum,
    min, max, avg, isum, imin, imax, and counts for the counts (count() is the
    sequence method): ``b = db.query_agg(s, start, end, 60_000);
    b.counts.sum(); b.max.max()``. Reading a column copies it out of the
    result; keep it in a variable rather than reading it in a loop. The
    buckets of the spread queries (query_spread*()) have five more columns:
    range, var_pop, var_samp, stddev_pop and stddev_samp, and those of the
    first and last queries (query_first_last*()) first_ts, last_ts, first,
    last, ifirst, ilast, delta and exact_delta; on other buckets reading them
    raises AttributeError.
    """

    @property
    def start(self) -> Any:
        """Bucket starts, ms since the epoch (int64)."""
    @property
    def counts(self) -> Any:
        """Number of known values per bucket (uint64); count() is the sequence method."""
    @property
    def sum(self) -> Any:
        """Sums (float64)."""
    @property
    def min(self) -> Any:
        """Smallest values (float64)."""
    @property
    def max(self) -> Any:
        """Largest values (float64)."""
    @property
    def isum(self) -> Any:
        """Exact sums of int64 and bool series (int64)."""
    @property
    def imin(self) -> Any:
        """Exact minimums of int64 and bool series (int64)."""
    @property
    def imax(self) -> Any:
        """Exact maximums of int64 and bool series (int64)."""
    @property
    def avg(self) -> Any:
        """Means, sum / count (0 for a bucket of nulls only) (float64)."""
    @property
    def range(self) -> Any:
        """max - min (float64; spread queries only)."""
    @property
    def var_pop(self) -> Any:
        """Population variances (float64; spread queries only)."""
    @property
    def var_samp(self) -> Any:
        """Sample variances (float64; spread queries only)."""
    @property
    def stddev_pop(self) -> Any:
        """Population standard deviations (float64; spread queries only)."""
    @property
    def stddev_samp(self) -> Any:
        """Sample standard deviations (float64; spread queries only)."""
    @property
    def first_ts(self) -> Any:
        """Times of the first known values, ms (int64; first and last queries only)."""
    @property
    def last_ts(self) -> Any:
        """Times of the last known values, ms (int64; first and last queries only)."""
    @property
    def first(self) -> Any:
        """First known values (float64; first and last queries only)."""
    @property
    def last(self) -> Any:
        """Last known values (float64; first and last queries only)."""
    @property
    def ifirst(self) -> Any:
        """Exact first values of int64, counter and bool series, a state's codes (int64)."""
    @property
    def ilast(self) -> Any:
        """Exact last values of int64, counter and bool series, a state's codes (int64)."""
    @property
    def delta(self) -> Any:
        """last - first: the change within each bucket (float64; first and last queries only)."""
    @property
    def exact_delta(self) -> Any:
        """ilast - ifirst, exact, for int64 and counter series (int64; first and last queries only).

        When a change does not fit an int64, the column is one of Python ints (dtype object).
        """
    @property
    def average(self) -> Any:
        """Readable alias for ``avg``."""
    @property
    def sample_counts(self) -> Any:
        """Readable alias for ``counts``."""
    @property
    def population_variance(self) -> Any:
        """Readable alias for ``var_pop`` (spread queries only)."""
    @property
    def sample_variance(self) -> Any:
        """Readable alias for ``var_samp`` (spread queries only)."""
    @property
    def population_std_dev(self) -> Any:
        """Readable alias for ``stddev_pop`` (spread queries only)."""
    @property
    def sample_std_dev(self) -> Any:
        """Readable alias for ``stddev_samp`` (spread queries only)."""
    def count(self, value: Any) -> int:
        """Number of buckets equal to `value` (the sequence method; the column is counts)."""
    def index(self, value: Any, start: int = 0, stop: int = ...) -> int:
        """Position of the first bucket equal to `value`; ValueError if there is none."""
    def __len__(self) -> int: ...
    @overload
    def __getitem__(self, i: int) -> Bucket: ...
    @overload
    def __getitem__(self, i: slice) -> Buckets: ...
    def __add__(self, other: list[Bucket] | Buckets) -> list[Bucket]: ...
    def __radd__(self, other: list[Bucket]) -> list[Bucket]: ...

@final
class BucketsMany(Sequence[Buckets]):
    """The buckets of many aggregate queries (query_agg_many()).

    result[i] is the Buckets of query i, and len(result) the number of
    queries. For whole-batch numpy work, result.buckets holds every query's
    buckets concatenated (columns start, count, sum, ...) and result.offsets
    (int64, one more than the queries) where each query's begin:
    ``b.buckets.counts[b.offsets[i]:b.offsets[i + 1]]`` are query i's counts.
    Without numpy the columns and offsets are lists. It is a
    collections.abc.Sequence of Buckets: a slice gives a list of them.
    """

    @property
    def buckets(self) -> Buckets:
        """Every query's buckets, concatenated in query order."""
    @property
    def offsets(self) -> Any:
        """Where each query's buckets begin in buckets (int64, queries + 1 entries)."""
    def count(self, value: Any) -> int:
        """Number of queries whose buckets equal `value` (the sequence method)."""
    def index(self, value: Any, start: int = 0, stop: int = ...) -> int:
        """Position of the first query whose buckets equal `value`; ValueError if there is none."""
    def __len__(self) -> int: ...
    @overload
    def __getitem__(self, i: int) -> Buckets: ...
    @overload
    def __getitem__(self, i: slice) -> list[Buckets]: ...

@final
class Many(Sequence[Any]):
    """The answer of a multi-series call (query_*_multi()).

    len(r) is the number of series, r.status their statuses (int32, 0 for
    success, else the TSDB_ERR_* code) and r.offsets (int64, one more than
    the series) where each series' rows or buckets begin in the columns,
    which hold every series' results concatenated in series order. r[i] is
    series i's result as the single call returns it, and raises TsdbError
    for a series that failed. Columns: r.ts and r.values for the values,
    LTTB and resample calls; r.buckets (a Buckets or TwaBuckets) for the bucket calls,
    whose columns read straight from r too (r.counts, r.sum, r.twa, ...).
    Without numpy the columns are lists.
    """

    @property
    def kind(self) -> Literal["values", "buckets", "spread", "first_last", "twa", "lttb", "resample"]:
        """The call that answered: "values", "buckets", "spread", "first_last",
        "twa", "lttb" or "resample".
        """
    @property
    def series(self) -> list[int]:
        """The series ids, in the order asked."""
    @property
    def status(self) -> Any:
        """Each series' status: 0, or the TSDB_ERR_* code it failed with (int32)."""
    @property
    def offsets(self) -> Any:
        """Where each series' rows or buckets begin in the columns (int64, series + 1 entries)."""
    @property
    def ok(self) -> bool:
        """True when every series succeeded."""
    def error_of(self, i: int) -> TsdbError | None:
        """The TsdbError of series i, or None if it succeeded."""
    @property
    def ts(self) -> Any:
        """Every series' timestamps, concatenated (the values, LTTB and resample calls)."""
    @property
    def values(self) -> Any:
        """Every series' values, concatenated; TypeError when the series have different types (use r[i])."""
    @property
    def buckets(self) -> Buckets | TwaBuckets:
        """Every series' buckets, concatenated: a Buckets (TwaBuckets for query_twa_multi())."""
    def __getattr__(self, name: str) -> Any: ...
    def __len__(self) -> int: ...
    @overload
    def __getitem__(self, i: int) -> Any: ...
    @overload
    def __getitem__(self, i: slice) -> list[Any]: ...

@final
class LatestMany(Sequence[Any]):
    """The answers of one latest call, in the order asked. `r[i]` is `(ts, value)` for series i's newest value,
    `(ts, None)` for a null (with_nulls=True), `None` when the series has no row, and raises TsdbError when
    its status is not 0 (NOTFOUND or DENIED).
    """
    @property
    def series(self) -> list[int]:
        """The series ids, in the order asked (empty for latest_by_name())."""
    @property
    def names(self) -> list[str] | None:
        """The names asked (latest_by_name()), else None."""
    @property
    def status(self) -> Any:
        """Each answer's status: 0, or a TSDB_ERR_* code (NOTFOUND, DENIED, INVALID)."""
    @property
    def kind(self) -> Any:
        """Each answer's kind: 0 a value, 1 a null (with_nulls=True), 2 no row (or a status)."""
    @property
    def ts(self) -> Any:
        """Each row's timestamp (ms); 0 where kind is 2."""
    @property
    def values(self) -> list[Any]:
        """Each value as a Python object (float, int or bool; a state is its code); None where kind is not 0."""
    @property
    def ok(self) -> bool:
        """True when every series was answered (no NOTFOUND or DENIED)."""
    def error_of(self, i: int) -> TsdbError | None:
        """The error of series i (a TsdbError, not raised), or None when it was answered."""
    def __len__(self) -> int: ...
    @overload
    def __getitem__(self, i: int) -> tuple[int, Any] | None: ...
    @overload
    def __getitem__(self, i: slice) -> list[tuple[int, Any] | None]: ...

@final
class TwaBucket:
    """One bucket of a time-weighted average (query_twa*()).

    The value is weighted by how long it held: area is its integral over
    time (value x ms), covered_ms the time the segments cover, and twa
    area / covered_ms (NaN when nothing is covered). count is the number of
    known readings in the bucket. Equal when every field is (floats bit for bit).
    """

    @property
    def start(self) -> int:
        """Start of the bucket, ms since the epoch (UTC); for a single bucket over
        the whole range, the start of the range.
        """
    @property
    def twa(self) -> float:
        """The time-weighted average, area / covered_ms (NaN when nothing is covered)."""
    @property
    def area(self) -> float:
        """The integral of the value over time, in value x ms."""
    @property
    def covered_ms(self) -> int:
        """The time covered by segments, in ms."""
    @property
    def count(self) -> int:
        """Known readings in the bucket (and in the query's range)."""
    @property
    def window_start(self) -> datetime | None:
        """Start of this time window as a UTC ``datetime.datetime``, or ``None`` when outside Python's representable year range (e.g. unbounded single bucket)."""
    @property
    def average(self) -> float:
        """Readable alias for ``twa`` (time-weighted average, NaN when uncovered)."""
    @property
    def covered_duration(self) -> timedelta:
        """Covered time as a ``datetime.timedelta``."""
    @property
    def sample_count(self) -> int:
        """Readable alias for ``count`` (number of known readings)."""
    @property
    def has_data(self) -> bool:
        """Whether this window has a finite covered time-weighted average."""

@final
class TwaBuckets(Sequence[TwaBucket]):
    """The buckets of a time-weighted average query, a column per field.

    A sequence of TwaBucket (len(), indexing, slicing, iteration, == with
    another TwaBuckets or a list of TwaBucket), and a numpy array per field
    over all buckets (a list without numpy): start, twa, area, covered_ms
    and counts (count() is the sequence method).
    """

    @property
    def start(self) -> Any:
        """Bucket starts, ms since the epoch (int64)."""
    @property
    def twa(self) -> Any:
        """Time-weighted averages (float64; NaN where nothing is covered)."""
    @property
    def average(self) -> Any:
        """Readable alias for ``twa``."""
    @property
    def sample_counts(self) -> Any:
        """Readable alias for ``counts``."""
    @property
    def area(self) -> Any:
        """Integrals of the value over time, value x ms (float64)."""
    @property
    def covered_ms(self) -> Any:
        """Time covered by segments, ms (int64)."""
    @property
    def counts(self) -> Any:
        """Known readings per bucket (uint64)."""
    def count(self, value: Any) -> int:
        """Number of buckets equal to `value` (the sequence method; the column is counts)."""
    def index(self, value: Any, start: int = 0, stop: int = ...) -> int:
        """Position of the first bucket equal to `value`; ValueError if there is none."""
    def __len__(self) -> int: ...
    @overload
    def __getitem__(self, i: int) -> TwaBucket: ...
    @overload
    def __getitem__(self, i: slice) -> TwaBuckets: ...

@final
class User:
    """A user of the server, from whoami() or user_list()."""

    @property
    def name(self) -> str:
        """The login name; "" from a server without login (--no-auth)."""
    @property
    def superuser(self) -> bool:
        """Every right on every series, user management and the database-wide operations."""
    @property
    def grants(self) -> list[tuple[str, str]]:
        """The grants as (selector, rights) pairs of strings, e.g. ("prefix:acme/", "read,insert"). A user's rights
        on a series are the union of those whose selector matches its name. The rights read back in grant(); a
        selector of a kind this client does not know (a later server's) shows as "kind#N:TEXT" and does not."""

# The storage numbers of one series (Client.series_stats()): "physical", rows and bytes as stored, including rows a newer write, a tombstone or retention hides until a merge removes them. Every number after "flags" is 0 when "status" is not 0.
#   status: 0, ERR_NOTFOUND (no such series, for a user who reads every series) or ERR_DENIED (no read right on it, whether or not it exists).
#   cls: The partition class, 0 to 3.
#   type: "float32", "float64", "int64", "bool" or "state"; None when status is not 0.
#   flags: Bit 2: no stored row at or after the retention cutoff (first_ts and last_ts are 0); 4: last_write_ms comes from a file time; 8: reads_err and writes_err are 0, the user does not read every series.
#   logical_bytes: Part rows times (8 + the width of the type).
#   resident_bytes: Bytes of its granules in the page cache, with resident=True; else 0.
#   reads_est: Queries in the last 60 to 120 seconds (sampled), 0 when the series is not in the hot-reads list.
#   live_rows: Reserved: 0.
SeriesStat = TypedDict(
    "SeriesStat",
    {
        "series": int,
        "status": int,
        "cls": int,
        "type": str | None,
        "flags": int,
        "rows": int,
        "nulls": int,
        "memtable_rows": int,
        "logical_bytes": int,
        "ts_bytes": int,
        "value_bytes": int,
        "index_bytes": int,
        "tomb_bytes": int,
        "parts": int,
        "partitions": int,
        "granules": int,
        "full_granules": int,
        "first_ts": int,
        "last_ts": int,
        "last_write_ms": int,
        "resident_bytes": int,
        "reads_est": int,
        "reads_err": int,
        "writes_est": int,
        "writes_err": int,
        "live_rows": int,
    },
)

# What a tenant's own requests cost (the counters of one tenant, per request, never per row).
TenantCaller = TypedDict(
    "TenantCaller",
    {
        "requests_query": int,
        "requests_insert": int,
        "requests_delete": int,
        "requests_admin": int,
        "requests_other": int,
        "rows_decoded": int,
        "rows_from_stats": int,
        "rows_from_memtable": int,
        "bytes_read": int,
        "result_rows": int,
        "query_us": int,
        "inserted_rows": int,
        "inserted_bytes": int,
        "errors_invalid": int,
        "errors_notfound": int,
        "errors_io": int,
        "errors_other": int,
        "denied_requests": int,
        "denied_series": int,
        "failed_logins": int,
    },
)

# One entry of a hot list; series 0 is the threshold (what a series not in the list weighs at most).
HotEntry = TypedDict(
    "HotEntry",
    {
        "kind": Literal["reads", "writes", "bytes_per_row"],
        "series": int,
        "estimate": int,
        "error": int,
    },
)

# One row of TenantStats: a tenant, summed over the volumes or in one volume.
#   status: 0, ERR_NOTFOUND (a prefix that is not in the tenant list) or ERR_DENIED.
#   volume: None: the sum over the volumes.
#   prefix: "" is the tenant "(none)".
#   caller: With caller=True, on the summed row.
#   hot: With hot > 0, on the summed row.
TenantRow = TypedDict(
    "TenantRow",
    {
        "status": int,
        "volume": int | None,
        "prefix": str,
        "partial": bool,
        "series": int,
        "series_created": int,
        "active_series_cur": int,
        "active_series_prev": int,
        "rows": int,
        "nulls": int,
        "logical_bytes": int,
        "ts_bytes": int,
        "value_bytes": int,
        "index_bytes": int,
        "granules": int,
        "ingested_rows": int,
        "ingested_bytes": int,
        "merged_rows": int,
        "merge_removed_rows": int,
        "retention_dropped_rows": int,
        "resident_bytes": int,
        "stale_s": int,
        "caller": TenantCaller | None,
        "hot": list[HotEntry],
    },
)

# The answer of Client.tenant_stats().
#   generation: Of the tenant list: one more at every change.
TenantStats = TypedDict(
    "TenantStats",
    {
        "partial": bool,
        "ingest_approx": bool,
        "generation": int,
        "list_hash": int,
        "parts_counted": int,
        "parts_listed": int,
        "rows": list[TenantRow],
    },
)


@final
class Stats:
    """Database statistics, as returned by Client.stats()."""

    @property
    def parts(self) -> int:
        """Parts (files of sorted rows) on disk."""
    @property
    def partitions(self) -> int:
        """Partitions (time ranges, one day each by default)."""
    @property
    def rows(self) -> int:
        """Rows stored in parts."""
    @property
    def bytes(self) -> int:
        """Bytes of the parts on disk."""
    @property
    def merges(self) -> int:
        """Merges of parts done since the server started."""
    @property
    def merged_rows(self) -> int:
        """Rows written by those merges."""
    @property
    def passthrough_granules(self) -> int:
        """Blocks of rows that merges copied without decompressing them."""
    @property
    def memtable_rows(self) -> int:
        """Rows held in memory (and in the write-ahead log), not yet in parts."""

@final
class QueryStats:
    """What the server did for this connection's previous query, as returned by
    Client.last_query_stats().

    The server stores rows in blocks ("granules") of up to 8192 rows, each
    with its count, sum, min and max. An aggregate over whole blocks reads
    those numbers instead of decompressing the rows.
    """

    @property
    def elapsed_s(self) -> float:
        """Seconds the server spent on the query."""
    @property
    def rows(self) -> int:
        """Rows covered: rows_decoded + rows_from_stats + memtable_rows."""
    @property
    def rows_decoded(self) -> int:
        """Rows decompressed (whole granules)."""
    @property
    def rows_from_stats(self) -> int:
        """Rows answered from granule statistics, without decompressing them."""
    @property
    def memtable_rows(self) -> int:
        """Rows read from memory (not yet in parts)."""
    @property
    def bytes(self) -> int:
        """Uncompressed size of the rows covered (timestamp and value)."""
    @property
    def bytes_read(self) -> int:
        """Compressed bytes of the granules decompressed."""
    @property
    def parts(self) -> int:
        """Parts with rows of the series in the range."""
    @property
    def granules(self) -> int:
        """Granules of those parts in the range."""
    @property
    def granules_from_stats(self) -> int:
        """Granules answered from their statistics."""
    @property
    def result_rows(self) -> int:
        """Rows, or buckets, returned."""
    @property
    def max_abs_error(self) -> float:
        """Upper bound on absolute error across any absolute-error lossy rows in the answer (0.0 if none)."""
    @property
    def max_rel_error(self) -> float:
        """Upper bound on relative error across any relative-error (mantissa) lossy rows in the answer (0.0 if none)."""
    @property
    def lossy_flags(self) -> int:
        """Bitmask of LOSSY_F_ABS, LOSSY_F_REL, LOSSY_F_DEADBAND, LOSSY_F_SWINGDOOR,
        LOSSY_F_SUMMARY and LOSSY_F_SUMMARY_APPROX (0 when every row in the answer is exact)."""
    @property
    def rows_from_summary(self) -> int:
        """Rows represented by summary granules (canonical or physical GT_SUMMARY)."""
    @property
    def granules_from_summary(self) -> int:
        """Summary granules read (canonical or physical GT_SUMMARY)."""
    @property
    def is_lossy(self) -> bool:
        """True if any lossy series contributed approximate values to the query answer."""
    def lossy_warning(self) -> str | None:
        """Returns a plain-text warning when the query spans a series with a declared client-side
        deadband or swinging-door filter, or None otherwise."""

@final
class LossyConfig:
    """Opt-in per-series error-bounded lossy compression configuration."""

    def __new__(
        cls, mode: str = "none", exp: int = 0, band: float = 0.0, from_ts: int = ..., max_gap_ms: int = 0
    ) -> LossyConfig: ...
    @staticmethod
    def lossless(from_ts: int = ...) -> LossyConfig:
        """Creates an exact lossless configuration (mode="none")."""
    @staticmethod
    def step10(exp: int, from_ts: int = ...) -> LossyConfig:
        """Creates a decimal step configuration (step = 10^-exp, max error = step/2)."""
    @staticmethod
    def step2(exp: int, from_ts: int = ...) -> LossyConfig:
        """Creates a binary step configuration (step = 2^-exp, max error = step/2)."""
    @staticmethod
    def mantissa(bits: int, from_ts: int = ...) -> LossyConfig:
        """Creates a mantissa truncation configuration keeping `bits` stored mantissa bits."""
    @staticmethod
    def bound(band: float, from_ts: int = ...) -> LossyConfig:
        """Creates an arbitrary error-bound configuration (±band > 0, Option B)."""
    @staticmethod
    def deadband(band: float, max_gap_ms: int = 0, from_ts: int = ...) -> LossyConfig:
        """Creates a declared client-side deadband / store-on-change filter (band >= 0, max_gap_ms >= 0)."""
    @staticmethod
    def swingdoor(band: float, max_gap_ms: int = 0, from_ts: int = ...) -> LossyConfig:
        """Creates a declared client-side swinging door filter (band >= 0, max_gap_ms >= 0)."""
    @property
    def mode(self) -> str:
        """Quantization or declared filter mode name."""
    @property
    def exp(self) -> int:
        """Mode exponent (0 for "none", "bound", "deadband", and "swingdoor")."""
    @property
    def band(self) -> float:
        """Error bound (> 0 for "bound", >= 0 for "deadband"/"swingdoor", 0.0 for all other modes)."""
    @property
    def from_ts(self) -> int:
        """Inclusive effective timestamp (LOSSY_TS_ALL / LOSSY_TS_NOW for sentinel)."""
    @property
    def max_gap_ms(self) -> int:
        """Forced-write max gap in ms for declared filter modes (0 = unbounded)."""

@final
class SeriesFilter:
    """Stateful client-side deadband (including store-on-change) or swinging-door filter."""

    @staticmethod
    def store_on_change(max_gap_ms: int = 0) -> SeriesFilter:
        """Creates a store-on-change filter (deadband with band = 0.0)."""
    @staticmethod
    def deadband(band: float, max_gap_ms: int = 0) -> SeriesFilter:
        """Creates a deadband filter (keeps samples when |val - anchor| > band or gap >= max_gap_ms)."""
    @staticmethod
    def swing_door(band: float, max_gap_ms: int = 0) -> SeriesFilter:
        """Creates a swinging-door trending (SDT) filter (band >= 0.0, max_gap_ms >= 0)."""
    def push(self, ts: int, val: float | None) -> list[tuple[int, float | None]]:
        """Pushes one (ts, val) sample into the filter and returns 0, 1, or 2 emitted (ts, val) tuples."""
    def filter(self, ts: _Timestamps, values: _TypedValues) -> tuple[list[int], list[float | None]]:
        """Filters parallel timestamp and float value sequences (supports None for nulls and numpy arrays)."""
    def flush(self) -> tuple[int, float] | None:
        """Emits and clears the pending swinging-door sample (if any). Returns None for deadband filters."""
    def reset(self) -> None:
        """Resets internal anchor/pending state and counters."""
    @property
    def config(self) -> LossyConfig:
        """The filter's LossyConfig representation."""
    @property
    def stats(self) -> dict[str, int]:
        """Dict of counters: {"input": int, "kept": int, "dropped": int}."""

@final
class LossyRule:
    """Active rule-based lossy default."""
    @property
    def id(self) -> int:
        """Monotonic per-volume rule id (`>= 1`)."""
    @property
    def volume(self) -> int:
        """Volume index (`0` = root)."""
    @property
    def flags(self) -> int:
        """Rule flags (`0` = future-only, `LOSSY_RULE_EXISTING` = existing + future)."""
    @property
    def existing(self) -> bool:
        """True if the rule also applies to existing matching series."""
    @property
    def selector(self) -> str:
        """Selector string (`all`, `prefix:...`, `name:...`, or `glob:...`)."""
    @property
    def first_id(self) -> int:
        """First local series id created after the rule was recorded."""
    @property
    def config(self) -> LossyConfig:
        """Lossy configuration applied by the rule."""

@final
class FeedCursor:
    """A position in one volume's change feed: every event of ``volume`` up to ``event`` is behind it.

    Store all of it (``bytes(cursor)``, 24 bytes that every client reads back with ``from_bytes()``) with what the
    events were applied to, the last one of each volume.
    """
    def __new__(cls, feed_id: int, event: int, check: int, volume: int) -> FeedCursor: ...
    @staticmethod
    def from_bytes(data: bytes) -> FeedCursor:
        """The position that ``bytes(cursor)`` wrote."""
    def __bytes__(self) -> bytes: ...
    def __hash__(self) -> int: ...
    def __eq__(self, other: object) -> bool: ...
    @property
    def feed_id(self) -> int:
        """The history the numbers belong to; a position of another one ends in ERR_FEED_RESET."""
    @property
    def event(self) -> int:
        """The last event behind the position."""
    @property
    def check(self) -> int:
        """The check of the record that holds ``event`` (0: none)."""
    @property
    def volume(self) -> int:
        """The volume."""

@final
class FeedEvent:
    """One event of the change feed, given to the callback of ``feed()``."""
    @property
    def kind(self) -> Literal["rows", "delete", "retention", "drop", "position", "end"]:
        """What happened: "rows", "delete", "retention", "drop", "position" or "end"."""
    @property
    def origin(self) -> str | None:
        """The write behind "rows" and "delete": "wal", "bulk", "replace" or "delete"; else None."""
    @property
    def cursor(self) -> FeedCursor:
        """The position right behind this event.

        Do not store that of an "end" event: it says nothing new, and a volume that could not be read at all has none
        (feed_id 0, which feed() refuses).
        """
    @property
    def complete(self) -> bool:
        """Whether the large insert or replace this event belongs to is complete with it (small writes always are).

        A "position" or "end" event can come in the middle of one: then it is not.
        """
    @property
    def commit_ms(self) -> int:
        """The server's clock when the write was logged, ms."""
    @property
    def series(self) -> int:
        """The series id, 0 when the event is of no single series."""
    @property
    def name(self) -> str:
        """The series' name, "" when the event is of no single series."""
    @property
    def series_flags(self) -> int:
        """The series' flags, as series_flags(): SERIES_UNIQUE_TS or 0; 0 when the event is of no single series.

        They say how a copy applies rows. With SERIES_UNIQUE_TS a row replaces the one of its time, and applying an
        event twice changes nothing. Without it a time may hold several rows, so add them; the rows of a "counter"
        series are deltas that add up. Those two must be applied once.
        """
    @property
    def slot_flags(self) -> int:
        """Protocol 19 durable slot event flags (`FEED_END_SLOT_INVALID`, `FEED_END_SLOT_MISSING`, `FEED_EV_SLOT_RESYNCING`)."""
    @property
    def value_type(self) -> str | None:
        """"rows": the series' value type; else None."""
    @property
    def ts(self) -> Any:
        """"rows": the timestamps, as query_values() returns them; else None. A time may repeat (see series_flags)."""
    @property
    def values(self) -> Any:
        """"rows": the values, as query_values() returns them; else None."""
    @property
    def start(self) -> int | None:
        """"delete": the first time deleted; else None."""
    @property
    def end(self) -> int | None:
        """"delete": the first time kept; "drop": partitions wholly before it are gone; else None."""
    @property
    def limit_ms(self) -> int | None:
        """"retention": the new limit in ms, 0 for none; else None."""
    @property
    def status(self) -> int:
        """"end": the ERR_* code this volume's feed ended with; else 0."""

@final
class SummaryPolicy:
    """Per-series age-based summary policy (`tsdb_summary_policy`)."""
    def __new__(cls, summarize_after_ms: int = 0, interval_ms: int = 0) -> SummaryPolicy: ...
    @staticmethod
    def disabled() -> SummaryPolicy:
        """Returns a disabled (lossless) summary policy."""
    @property
    def summarize_after_ms(self) -> int:
        """Age threshold in ms (`0` = disabled)."""
    @property
    def interval_ms(self) -> int:
        """Summary bucket interval in ms (`0` when disabled)."""
    @property
    def is_enabled(self) -> bool:
        """True if summarization is enabled."""

@final
class SummaryRule:
    """Active rule-based age summary policy (`tsdb_summary_rule`)."""
    @property
    def id(self) -> int:
        """Monotonic per-volume summary rule id (`>= 1`)."""
    @property
    def volume(self) -> int:
        """Volume index (`0` = root)."""
    @property
    def flags(self) -> int:
        """Rule flags (`0` = future-only, `LOSSY_RULE_EXISTING` = existing + future)."""
    @property
    def existing(self) -> bool:
        """True if the rule also applies to existing matching series."""
    @property
    def selector(self) -> str:
        """Selector string (`all`, `prefix:...`, `name:...`, or `glob:...`)."""
    @property
    def first_id(self) -> int:
        """First local series id created after the rule was recorded (`0` over the network)."""
    @property
    def policy(self) -> SummaryPolicy:
        """Summary policy applied by the rule."""

@final
class LossyBound:
    """Conservative upper error bound over a query range."""

    @property
    def max_abs_error(self) -> float:
        """Conservative upper bound on absolute error across the range (0.0 if none)."""
    @property
    def max_rel_error(self) -> float:
        """Conservative upper bound on relative error across the range (0.0 if none)."""
    @property
    def flags(self) -> int:
        """Bitmask of LOSSY_F_ABS and LOSSY_F_REL (0 when exact)."""
    @property
    def is_lossy(self) -> bool:
        """True if any lossy setting applies to the range."""

@final
class Client:
    """One TCP connection to tsdbd.

    Use it as a context manager (``with Client(...) as c:``) or call close().
    Network calls release the GIL: threads can share one client (they take
    turns) or open one each.

    Args:
        host: Server name or address.
        port: Server port (7070 by default).
        timeout: Seconds to wait for the connection and for every later read
            or write; None (the default) gives up on the connect after 10 s
            and lets every later call wait forever. A call that times out
            raises TsdbError (ERR_IO) and closes the client.
        keepalive: Turn TCP keepalive on (the default): after 30 s of silence
            the client probes every 10 s and drops the connection after 3
            unanswered probes, where the platform allows.
        user: The user to log in as (SCRAM-SHA-256), when the server asks
            for a login. The password never travels, and the connect fails
            unless the server proves it holds the user's verifier. PBKDF2
            runs once per process for a user and password: later connects,
            a Pool's included, reuse the keys.
        password: The user's password (its UTF-8 bytes, without
            normalization; ASCII is safest): 1 to PASSWORD_MAX (1023) bytes
            without NUL, in every client and the CLI.
        password_file: Read the password from the first line of this file
            instead, without the LF or CR LF that ends it, at every login.
        require_auth: Refuse (ERR_AUTH) a server that does not ask for a
            login (--no-auth). Otherwise such a server is used without one.
        retry: Seconds one request may be retried: tsdbd answers UNAVAILABLE when a volume's storage is down
            and MOVED when another node owns it, both meaning the request was not applied, so the client waits what
            the reply asks for, follows a MOVED and sends the request again until this budget is spent; then the call
            raises TsdbUnavailable or TsdbMoved. 30 by default; 0 turns retries off.

    Raises:
        TsdbError: The connection failed; ERR_AUTH when the login failed (an
            unknown user and a wrong password look alike), the server did not
            prove its signature, it asks for a login and none was given, or
            require_auth is set and it asks for none; ERR_INVALID, naming
            the file, when password_file cannot be read or its first line is
            not a password (a mistake to fix, not a network error to retry).
        ValueError: timeout is not a positive number, a user has neither
            password nor password_file, or password breaks the rule above.
    """

    def __new__(
        cls,
        host: str = "127.0.0.1",
        port: int = 7070,
        timeout: float | None = None,
        keepalive: bool = True,
        *,
        user: str | None = None,
        password: str | None = None,
        password_file: str | os.PathLike[str] | None = None,
        require_auth: bool = False,
        retry: float = 30.0,
        tls: bool = False,
        ca_file: str | os.PathLike[str] | None = None,
        ca_pem: bytes | None = None,
        cert_file: str | os.PathLike[str] | None = None,
        key_file: str | os.PathLike[str] | None = None,
        cert_pem: bytes | None = None,
        key_pem: bytes | None = None,
        sni_host: str | None = None,
        tls_verify: bool = True,
        tls_insecure: bool = False,
        auto_reconnect: bool = False,
        reconnect_initial_ms: int | None = None,
        reconnect_max_ms: int | None = None,
        reconnect_max_attempts: int | None = None,
    ) -> Client: ...
    @staticmethod
    def connect_nodes(
        nodes: str,
        timeout: float | None = None,
        keepalive: bool = True,
        *,
        user: str | None = None,
        password: str | None = None,
        password_file: str | os.PathLike[str] | None = None,
        require_auth: bool = False,
        retry: float = 30.0,
        tls: bool = False,
        ca_file: str | os.PathLike[str] | None = None,
        ca_pem: bytes | None = None,
        cert_file: str | os.PathLike[str] | None = None,
        key_file: str | os.PathLike[str] | None = None,
        cert_pem: bytes | None = None,
        key_pem: bytes | None = None,
        sni_host: str | None = None,
        tls_verify: bool = True,
        tls_insecure: bool = False,
        auto_reconnect: bool = False,
        reconnect_initial_ms: int | None = None,
        reconnect_max_ms: int | None = None,
        reconnect_max_attempts: int | None = None,
    ) -> Client:
        """Connects to the first of several nodes that answers.

        Args:
            nodes: "host:port,host:port,..." (IPv6 as "[::1]:7070"; a node without a port is on 7070).
                The list is shuffled once, so a fleet of clients spreads over the nodes. The client
                keeps it: a MOVED reply without an address, or an address that cannot be reached,
                goes on to the next node.
            timeout, keepalive, user, password, password_file, require_auth, retry: As for Client().
            tls, ca_file, ca_pem, cert_file, key_file, cert_pem, key_pem, sni_host, tls_verify,
                tls_insecure, auto_reconnect, reconnect_initial_ms, reconnect_max_ms,
                reconnect_max_attempts: TLS/mTLS/SNI and automatic reconnect options, as for Client().

        Raises:
            TsdbError: No node answered (the last error), or the login failed (ERR_AUTH).
            ValueError: The list is empty or a node is not a host:port.
        """
    @property
    def is_tls(self) -> bool:
        """Whether this connection is encrypted with TLS."""
    def reconnect(self) -> None:
        """Re-establishes the underlying connection (and TLS + SCRAM login) using the configured address(es)."""
    def set_retry(self, retry: float) -> None:
        """Sets the time budget of one request's retries, in seconds; 0 turns retries off.

        tsdbd answers UNAVAILABLE when a volume's storage is down and MOVED when another node owns it:
        both mean the request was not applied. The client waits what the reply asks for (retry_after),
        follows a MOVED and sends the request again until the budget is spent; then the call raises
        TsdbUnavailable or TsdbMoved. The default is 30 seconds.

        Raises:
            ValueError: retry is negative, not finite, or under a nanosecond.
            TsdbError: The client is closed.
        """
    def topology(self) -> dict[str, Any]:
        """The nodes and volumes the server lists (protocol 13): a dict with generation, nodes (dicts of node_id,
        alive, addr; addr "" is the node that answered) and volumes (dicts of volume, role, health, epoch,
        reason, domain, since_ms, owner, server, addr and path; path only for a superuser). A single server
        lists itself and every volume it serves. On a cluster node every volume has one entry per replica: owner
        and addr are that entry's member (its node id and client address), so the leader is the entry whose role
        is OWNER.

        Raises:
            TsdbError: The client is closed or the call failed.
        """
    def status(self) -> str:
        """The server's status as key=value lines (a superuser).

        Raises:
            TsdbError: ERR_DENIED for a user who is no superuser; the client is closed.
        """
    def set_timeout(self, timeout: float | None) -> None:
        """Changes how long a call waits for the server, in seconds; None waits forever.

        The limit applies to each wait for the server (sending or receiving), not
        to a whole call. A call that times out raises TsdbError (ERR_IO) and closes
        the client: connect again.

        Raises:
            ValueError: timeout is not a positive number.
            TsdbError: The client is closed.
        """
    @property
    def timeout(self) -> float | None:
        """The timeout in seconds set at connect or by set_timeout; None waits forever.

        Raises:
            TsdbError: The client is closed.
        """
    def close(self) -> None:
        """Waits for pending inserts, then closes the connection.

        Closing twice is fine. Any later call raises TsdbError (ERR_IO).

        Raises:
            TsdbError: The first error among the pending inserts.
        """
    def __enter__(self) -> Client:
        """Returns the client itself, to use in a with statement."""
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> bool:
        """Closes the client at the end of a with block.

        If the block succeeded, this waits for pending inserts as close()
        does; if it raised, the connection is dropped at once.
        """
    def protocol_version(self) -> int:
        """Returns the protocol version the server speaks (up to 15; floor 12)."""
    def series(self, name: str, create: bool = True) -> int:
        """Returns the id of a series, creating it (as float32) if needed.

        The id is a 64-bit int that names the series' volume: keep it as it is (do not store it in 32 bits)
        and do not count on ids being 0, 1, 2 and so on.

        Args:
            name: The series name, such as "pump7.flow".
            create: If False, do not create the series.

        Raises:
            TsdbError: ERR_NOTFOUND if create is False and there is no such series.
        """
    def series_at(self, name: str, path: str) -> int:
        """Returns the id of a series, creating it (as float32) in a volume if needed.

        Args:
            name: The series name.
            path: A volume on the server for the new series, one the operator
                added (`tsdb <dir> volume add`; else ERR_NOTFOUND); it only
                matters when the series is created.
        """
    def series_create(
        self,
        name: str,
        value_type: _ValueType = "float32",
        path: str | None = None,
        unique_ts: bool = False,
    ) -> int:
        """Returns the id of a series of a given value type, creating it if needed.

        Args:
            name: The series name.
            value_type: "float32", "float64", "int64", "bool", "state" or "counter".
            path: A volume on the server for the new series, one the operator
                added (`tsdb <dir> volume add`; else ERR_NOTFOUND); None
                means the database directory.
            unique_ts: If True, enforce unique timestamps (last-write-wins).
                Default False allows duplicate same-millisecond timestamps preserved
                in insertion order. Rejected for "counter" series.

        Raises:
            TsdbError: ERR_INVALID if the series exists with another type or flags.
            ValueError: Unknown value_type.
        """
    def series_type(self, id: int) -> _ValueType:
        """Returns the value type of a series: "float32", "float64", "int64", "bool", "state" or "counter".

        Raises:
            TsdbError: ERR_NOTFOUND if there is no such series.
        """
    def series_flags(self, id: int) -> int:
        """Returns the immutable series flags bitmask (see SERIES_UNIQUE_TS).

        Raises:
            TsdbError: ERR_NOTFOUND if there is no such series.
        """
    def series_list(self, prefix: str = "", limit: int = 0, cursor: int = 0) -> dict[str, Any]:
        """Lists series matching `prefix` visible to the caller, in ascending (volume, local_id) order.

        Returns a dict `{"series": [{"id", "value_type", "flags", "unique_ts", "name"}, ...], "next_cursor": int}`.
        """
    def counter_create(self, name: str, path: str | None = None) -> int:
        """Creates or opens a fast persistent counter series ("counter")."""
    def counter_add(self, series: int, ts: int, delta: int = 1) -> None:
        """Adds `delta` (default 1) to counter `series` at timestamp `ts` (ms since the epoch)."""
    def counter_increment(self, series: int, ts: int) -> None:
        """Increments counter `series` by +1 at timestamp `ts` (ms since the epoch)."""
    def counter_add_batch(
        self,
        series: int,
        ts: _Timestamps,
        deltas: _Timestamps,
        *,
        wait: bool = True,
    ) -> None:
        """Adds a batch of `deltas` to counter `series` at timestamps `ts`."""
    def counter_total(self, series: int, start: int | None = None, end: int | None = None) -> int:
        """Returns the clamped int64 range total of counter `series` in `[start, end)`, or 0 if empty."""
    def series_name(self, id: int) -> str:
        """Returns the name of a series.

        Raises:
            TsdbError: ERR_NOTFOUND if there is no such series.
        """
    def state(self, series: int, name: str) -> int:
        """Returns the code of a state name, creating it if needed.

        State series store small integer codes; the server keeps their names.
        Codes start at 1 and never change.

        Args:
            series: A series id; its volume holds the names.
            name: The state name, such as "running".
        """
    def state_lookup(self, series: int, name: str) -> int:
        """Returns the code of an existing state name.

        Raises:
            TsdbError: ERR_NOTFOUND if the name has no code.
        """
    def state_name(self, series: int, code: int) -> str:
        """Returns the name of a state code.

        Raises:
            TsdbError: ERR_NOTFOUND for an unknown code.
        """
    def state_names(self, series: int, codes: _TypedValues) -> list[str | None]:
        """Returns the names of many state codes.

        Args:
            series: A series id; its volume holds the names.
            codes: A list, array or masked array of codes, as query_values
                returns them. None and masked entries give None.

        Returns:
            A list of names. Names are cached in the client.
        """
    def insert_series(self, series: int, ts: _Timestamps, values: _Values) -> None:
        """Inserts float32 rows into one series and waits until the server has them.

        Writing a timestamp that already has a value adds a second row; in a series
        made with unique_ts=True it replaces the value: the last write wins.

        Args:
            series: The series id.
            ts: Timestamps, ms since the epoch: a list of ints or an int64 array.
            values: One float per timestamp: a list or a float32/float64 array.

        Raises:
            TsdbError: The server refused the rows (ERR_INVALID for a series
                that is not float32).
        """
    def insert(self, series: _SeriesIds, ts: _Timestamps, values: _Values) -> None:
        """Inserts float32 rows into many series and waits.

        Args:
            series: The series id of each row: a list of ints, or a uint64 or int64 array.
            ts: The timestamp of each row, ms since the epoch.
            values: The value of each row.
        """
    def insert_series_async(self, series: int, ts: _Timestamps, values: _Values) -> None:
        """Sends float32 rows of one series without waiting for the answer.

        Faster for many small inserts. An error is raised by wait(), or by
        the next call that waits for the server.
        """
    def insert_async(self, series: _SeriesIds, ts: _Timestamps, values: _Values) -> None:
        """Sends float32 rows of many series without waiting; see insert_series_async()."""
    def insert_series_values(
        self, series: int, ts: _Timestamps, values: _TypedValues, *, value_type: _ValueType | None = None
    ) -> None:
        """Inserts values of any type, with nulls, into one series and waits.

        Args:
            series: The series id.
            ts: Timestamps, ms since the epoch.
            values: A list with None for nulls, a numpy array, or a numpy
                masked array (masked = null).
            value_type: The series' type. None asks the server once and
                remembers it.

        Raises:
            TsdbError: ERR_INVALID if value_type is not the series' type.
        """
    def insert_values(
        self, series: _SeriesIds, ts: _Timestamps, values: _TypedValues, *, value_type: _ValueType | None = None
    ) -> None:
        """Inserts values of any type into many series of that type and waits.

        As insert_series_values(), with a series id per row.
        """
    def insert_series_values_async(
        self, series: int, ts: _Timestamps, values: _TypedValues, *, value_type: _ValueType | None = None
    ) -> None:
        """Sends values of any type into one series without waiting; see insert_series_async()."""
    def insert_values_async(
        self, series: _SeriesIds, ts: _Timestamps, values: _TypedValues, *, value_type: _ValueType | None = None
    ) -> None:
        """Sends values of any type into many series without waiting; see insert_series_async()."""
    def wait(self) -> None:
        """Waits for the answers to all inserts sent without waiting.

        Raises:
            TsdbError: The first error among them.
        """
    @property
    def pending(self) -> int:
        """Number of inserts sent but not yet answered."""
    def set_compression(self, level: int) -> None:
        """Sets how much inserts are compressed (zstd level).

        Args:
            level: 0 turns compression off; -1 (the default) is fast, higher
                levels compress more, lower negative levels are faster still.

        Raises:
            TsdbError: ERR_INVALID for a level zstd does not have.
        """
    @property
    def compression(self) -> int:
        """The zstd level of inserts (0: off)."""
    @property
    def bytes_sent(self) -> int:
        """Bytes this client has written to the network so far."""
    def query_raw(
        self,
        series: int,
        start: int | None = None,
        end: int | None = None,
        *,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        numpy: bool | None = None,
    ) -> tuple[Any, Any]:
        """Returns the raw rows of a float32 series.

        Args:
            series: The series id.
            start: First timestamp to include (ms); None for no lower limit.
            end: Timestamp to stop before (ms); None for no upper limit.
            order: "asc" (oldest first) or "desc" (newest first).
            limit: At most this many rows; None for all, 0 for none.
            filter: Only rows whose value lies in (min, max), both inclusive and
                None for no bound, or equals one value; nulls and NaN never match.
                ints compare exactly (one beyond int64 as a double), a float makes both doubles.
            numpy: True for numpy arrays, False for lists, None for numpy
                arrays if numpy is installed.

        Returns:
            (timestamps, values): int64 and float32 arrays, or lists of int and
            float. Nulls read as NaN.

        Raises:
            TsdbError: ERR_INVALID for a series that is not float32 (use
                query_values()).
        """
    def query_points(
        self,
        series: int,
        start: int | None = None,
        end: int | None = None,
        *,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        numpy: bool | None = None,
    ) -> tuple[Any, Any]:
        """The same as query_raw() (its name in the Rust and C clients)."""
    def query_values(
        self,
        series: int,
        start: int | None = None,
        end: int | None = None,
        *,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        numpy: bool | None = None,
    ) -> tuple[Any, Any]:
        """Returns the raw rows of a series of any type, with nulls.

        Takes the same arguments as query_raw().

        Returns:
            (timestamps, values). With numpy: an int64 array and a
            numpy.ma.MaskedArray (masked = null) of float32, float64, int64,
            bool or uint32 (state codes). Without: two lists, None for nulls.
        """
    def query_agg(
        self,
        series: int,
        start: int | None = None,
        end: int | None = None,
        interval_ms: int = 0,
        *,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        approximate: bool = False,
    ) -> Buckets:
        """Aggregates a series into buckets of a fixed length.

        Args:
            series: The series id.
            start: First timestamp to include (ms); None for no lower limit.
            end: Timestamp to stop before (ms); None for no upper limit.
            interval_ms: Bucket length in ms; buckets start at multiples of it
                since the epoch. 0 gives one bucket for the whole range.
            order: "asc" (oldest first) or "desc" (newest first).
            limit: At most this many buckets; None for all, 0 for none.
            filter: Only rows whose value lies in (min, max), both inclusive and
                None for no bound, or equals one value; nulls and NaN never match.
                ints compare exactly (one beyond int64 as a double), a float makes both doubles.

        Returns:
            Buckets: a sequence of Bucket with a numpy array per field
            (b.counts, b.sum, ...); empty buckets are left out.

        Raises:
            TsdbError: ERR_INVALID for a negative interval, ERR_TOO_MANY_BUCKETS
                if the range holds too many buckets.
        """
    def query_group(
        self,
        series: int,
        start: int | None = None,
        end: int | None = None,
        *,
        unit: _Unit | None = None,
        count: int = 1,
        timezone: _TimeZone | None = None,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        approximate: bool = False,
    ) -> Buckets:
        """Aggregates a series by calendar periods, such as days in a time zone.

        Days, weeks (from Monday), months, quarters and years follow the local
        calendar: a day across a daylight saving change lasts 23 or 25 hours.
        Seconds, minutes and hours have a fixed length. For a zone other than
        UTC the client computes where the local periods begin and sends those
        times (query_bounds()).

        Args:
            series: The series id.
            start: First timestamp to include (ms); None for no lower limit.
            end: Timestamp to stop before (ms); None for no upper limit.
            unit: "second", "minute", "hour", "day", "week", "month",
                "quarter" or "year"; None gives one bucket for the whole range.
            count: Units per bucket, counted from 1970 (count=15 with
                unit="minute" gives quarter hours).
            timezone: "UTC" (or None), a fixed offset such as "+02:00", an
                IANA name such as "Europe/Oslo", or a zoneinfo.ZoneInfo.
            order: "asc" (oldest first) or "desc" (newest first).
            limit: At most this many buckets; None for all.
            filter: Only rows whose value lies in (min, max), both inclusive and
                None for no bound, or equals one value; nulls and NaN never match.
                ints compare exactly (one beyond int64 as a double), a float makes both doubles.

        Returns:
            Buckets (a sequence of Bucket, with numpy columns); empty buckets
            are left out. A bucket's start is
            the UTC time its local period begins.

        Raises:
            TsdbError: ERR_INVALID for an unknown time zone.
            ValueError: Unknown unit or order.
        """
    def query_bounds(
        self,
        series: int,
        bounds: _Timestamps,
        start: int | None = None,
        end: int | None = None,
        *,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        approximate: bool = False,
    ) -> Buckets:
        """Aggregates a series into buckets that start at the given times.

        Bucket i holds the rows from bounds[i] up to bounds[i + 1]; the last
        one holds the rows up to end. Rows before bounds[0] are left out.
        calendar_bounds() computes such bounds for local days, weeks, months,
        quarters or years; query_group() does both steps.

        Args:
            series: The series id.
            bounds: Bucket starts, ms since the epoch, strictly increasing: a
                list of ints or an int64 array.
            start: First timestamp to include (ms); None for no lower limit.
            end: Timestamp to stop before (ms); None for no upper limit.
            order: "asc" (oldest first) or "desc" (newest first).
            limit: At most this many buckets; None for all.
            filter: Only rows whose value lies in (min, max), both inclusive and
                None for no bound, or equals one value; nulls and NaN never match.
                ints compare exactly (one beyond int64 as a double), a float makes both doubles.

        Returns:
            Buckets (a sequence of Bucket, with numpy columns); empty buckets
            are left out.

        Raises:
            TsdbError: ERR_INVALID if bounds is empty or does not increase.
        """
    def query_spread(
        self,
        series: int,
        start: int | None = None,
        end: int | None = None,
        interval_ms: int = 0,
        *,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        approximate: bool = False,
    ) -> Buckets:
        """Count, sum, min and max like query_agg(), and the spread of the values
        in each bucket: range (max - min), population and sample variance and
        standard deviation.

        Takes the arguments of query_agg(). The variance is computed from the
        granule statistics where whole granules fall in a bucket, so it costs
        about what query_agg() does.

        Returns:
            Buckets with the columns range, var_pop, var_samp, stddev_pop and
            stddev_samp beside the usual ones (and Bucket objects with those
            fields). Variances are NaN for a bucket of nulls only, the sample
            ones also for a single value.

        Raises:
            TsdbError: ERR_INVALID for a negative interval.
        """
    def query_spread_group(
        self,
        series: int,
        start: int | None = None,
        end: int | None = None,
        *,
        unit: _Unit | None = None,
        count: int = 1,
        timezone: _TimeZone | None = None,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        approximate: bool = False,
    ) -> Buckets:
        """The spread by calendar periods: query_group() with the columns of
        query_spread(). Takes the arguments of query_group().
        """
    def query_spread_bounds(
        self,
        series: int,
        bounds: _Timestamps,
        start: int | None = None,
        end: int | None = None,
        *,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        approximate: bool = False,
    ) -> Buckets:
        """The spread in buckets that start at the given times: query_bounds()
        with the columns of query_spread(). Takes the arguments of query_bounds().
        """
    def query_first_last(
        self,
        series: int,
        start: int | None = None,
        end: int | None = None,
        interval_ms: int = 0,
        *,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        approximate: bool = False,
    ) -> Buckets:
        """Count, sum, min and max like query_agg(), and the first and the last
        known value of each bucket with their times: open, high, low and close
        of a candle, or a counter's change (last - first).

        Takes the arguments of query_agg(). Nulls are skipped. Whole granules
        answer from their metadata, so it costs about what query_agg() does.

        Returns:
            Buckets with the columns first_ts, last_ts, first, last, ifirst,
            ilast (the exact values of int64, counter, bool and state series),
            delta (last - first) and exact_delta beside the usual ones (and
            Bucket objects with those fields). In a bucket of nulls only,
            first and last are NaN.

        Raises:
            TsdbError: ERR_INVALID for a negative interval, or a server before
                protocol version 18.
        """
    def query_first_last_group(
        self,
        series: int,
        start: int | None = None,
        end: int | None = None,
        *,
        unit: _Unit | None = None,
        count: int = 1,
        timezone: _TimeZone | None = None,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        approximate: bool = False,
    ) -> Buckets:
        """The first and last values by calendar periods: query_group() with the
        columns of query_first_last(). Takes the arguments of query_group().
        """
    def query_first_last_bounds(
        self,
        series: int,
        bounds: _Timestamps,
        start: int | None = None,
        end: int | None = None,
        *,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        approximate: bool = False,
    ) -> Buckets:
        """The first and last values in buckets that start at the given times:
        query_bounds() with the columns of query_first_last().
        """
    def query_twa(
        self,
        series: int,
        start: int | None = None,
        end: int | None = None,
        interval_ms: int = 0,
        *,
        method: _TwaMethod = "step",
        max_gap_ms: int = 0,
        order: _Order = "asc",
        limit: int | None = None,
        approximate: bool = False,
    ) -> TwaBuckets:
        """Time-weighted averages: each reading weighted by how long it held
        (order and limit as in query_agg()).

        A reading made once an hour counts as much as an hour of readings made
        every second. Use it for values sampled irregularly or on change.

        Args:
            series: The series id.
            start: First timestamp to include (ms); None for no lower limit.
            end: Timestamp to stop before (ms); None for no upper limit.
            interval_ms: Bucket length in ms; 0 gives one bucket for the range.
            method: "step" (a value holds until the next reading) or "linear"
                (a straight line between readings).
            max_gap_ms: A gap between readings longer than this covers nothing
                (the value is stale there); 0 for no limit.
            order: "asc" (oldest first) or "desc" (newest first).
            limit: At most this many buckets; None for all, 0 for none.

        Returns:
            TwaBuckets: a sequence of TwaBucket with numpy columns start,
            twa, area, covered_ms and counts.

        Raises:
            TsdbError: ERR_INVALID for a negative interval.
            ValueError: Unknown method or order.
        """
    def query_twa_group(
        self,
        series: int,
        start: int | None = None,
        end: int | None = None,
        *,
        unit: _Unit | None = None,
        count: int = 1,
        timezone: _TimeZone | None = None,
        method: _TwaMethod = "step",
        max_gap_ms: int = 0,
        order: _Order = "asc",
        limit: int | None = None,
        approximate: bool = False,
    ) -> TwaBuckets:
        """Time-weighted averages by calendar periods (days in a time zone, ...).
        Takes the arguments of query_group() and method and max_gap_ms of query_twa().
        """
    def query_twa_bounds(
        self,
        series: int,
        bounds: _Timestamps,
        start: int | None = None,
        end: int | None = None,
        *,
        method: _TwaMethod = "step",
        max_gap_ms: int = 0,
        order: _Order = "asc",
        limit: int | None = None,
        approximate: bool = False,
    ) -> TwaBuckets:
        """Time-weighted averages in buckets that start at the given times.
        Takes the arguments of query_bounds() and method and max_gap_ms of query_twa().
        """
    def query_lttb(
        self,
        series: int,
        threshold: int,
        start: int | None = None,
        end: int | None = None,
        *,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        numpy: bool | None = None,
    ) -> tuple[Any, Any]:
        """Downsamples a series for a chart: at most threshold rows that keep the
        shape of the line (Largest-Triangle-Three-Buckets).

        The first and last rows are always kept; a range of threshold rows or
        fewer comes back whole.

        Args:
            series: The series id.
            threshold: How many rows to keep at most, at least 3.
            start: First timestamp to include (ms); None for no lower limit.
            end: Timestamp to stop before (ms); None for no upper limit.
            order: "asc" (oldest first) or "desc" (newest first): the same
                rows, in that order.
            limit: At most this many of the chosen rows; None for all.
            filter: Only rows whose value lies in (min, max), both inclusive and
                None for no bound, or equals one value; nulls and NaN never match.
                ints compare exactly (one beyond int64 as a double), a float makes both doubles.
            numpy: As for query_values().

        Returns:
            (timestamps, values), as query_values() returns them.

        Raises:
            TsdbError: ERR_INVALID for a threshold below 3 or a state series.
        """
    def feed(
        self,
        callback: Callable[[FeedEvent], object],
        *,
        series: Sequence[int] | Buffer | None = None,
        select: Sequence[str] | None = None,
        volumes: Sequence[int] | None = None,
        cursors: Sequence[FeedCursor] | None = None,
        from_oldest: bool = False,
        replica_ok: bool = False,
        slot: str | None = None,
        numpy: bool | None = None,
    ) -> None:
        """Follows the change feed: calls ``callback(event)`` with every write of the
        selected series, in the order that decides last-write-wins within a volume,
        once a crash can no longer take the write back.

        Blocks until the callback returns False (or raises). Use a client of its own for it:
        any other call on this one raises ERR_INVALID meanwhile, also one that was already
        waiting for its turn. The feed has to be on (``tsdb DIR feed enable``).

        Store the last ``event.cursor`` of every volume, those of "position" events too (not of
        "end" events), with what the events were applied to, and pass them all in ``cursors`` to
        go on after a restart. What follows a stored position comes again, with the same numbers.
        That does no harm to a series with unique timestamps; for the others (see
        ``event.series_flags``) store the position in the same transaction as the rows.

        Events of kind "position" say how far everything has come: one per volume first of all,
        then about once a second those of the volumes that moved, and at least every 5 s when
        nothing is written: a callback can stop there.

        Args:
            callback: Called with a FeedEvent; return False to stop, anything else goes on.
            series: The series ids wanted; None for those of ``select``.
            select: Names wanted: "all", "prefix:P", "name:N" or "glob:G"; with neither,
                every series the user may read.
            volumes: The volumes to read; None for all, also those added later.
            cursors: FeedCursor positions to go on from, at most one per volume. A volume
                without one starts at now when there are none at all, else at its oldest event,
                because it was not read yet.
            from_oldest: Every volume without a cursor starts at the oldest event still kept.
            numpy: As for query_values().

        Raises:
            ValueError: ``series``, ``select`` or ``volumes`` is empty (leave it out for all).
            TsdbError: Once every volume ended, the last one's status: ERR_FEED_GONE (events
                after the position were removed already) and ERR_FEED_RESET (the position is
                of another history) both mean: copy the volume again; ERR_INVALID without a
                feed and from a server before protocol version 18; ERR_UNAVAILABLE when the
                server stops; ERR_NOMEM when it serves as many streams as ``--feed-streams``
                allows; ERR_IO when the connection is lost: go on from the stored positions with
                a new client, or with this one when it has auto_reconnect. The subscription is
                never sent again by itself.
        """
    def feed_info(self) -> list[dict[str, Any]]:
        """The change feed of every volume: a list of dicts with ``volume``, ``on``, ``feed_id``,
        ``floor_event`` (every event up to it was removed), ``last_event`` (the newest on
        disk: how far behind a consumer is), ``retention_s``, ``min_free_pct``, ``max_bytes``,
        ``retained_segments`` and ``retained_bytes``.
        """
    def feed_slot_create(
        self,
        name: str,
        *,
        owner: str | None = None,
        volumes: Sequence[int] | None = None,
        max_age_s: int = 0,
        max_bytes: int = 0,
        reset: bool = False,
        from_oldest: bool = False,
    ) -> list[FeedCursor]:
        """Creates (or with ``reset=True``, resets) a durable change-feed slot (Protocol 19)."""
    def feed_advance(
        self,
        name: str,
        cursors: Sequence[FeedCursor],
        *,
        resynced: bool = False,
    ) -> None:
        """Advances durable change-feed slot ``name`` on ``cursors`` (Protocol 19)."""
    def feed_slot_drop(self, name: str) -> None:
        """Drops durable change-feed slot ``name`` (Protocol 19)."""
    def feed_slot_list(self) -> list[dict[str, Any]]:
        """Lists durable change-feed slots visible to this caller (Protocol 19)."""
    def query_resample(
        self,
        series: int,
        start: int,
        end: int,
        step_ms: int,
        *,
        method: _ResampleMethod = "previous",
        max_gap_ms: int = 0,
        order: _Order = "asc",
        limit: int | None = None,
        approximate: bool = False,
        numpy: bool | None = None,
    ) -> tuple[Any, Any]:
        """The values of a series on a regular grid: one for each time start,
        start + step_ms, ... below end, made from the readings around it. It
        rebuilds a regular series from one stored on change (deadband,
        swinging door) and puts series of different rates on one time axis.

        Args:
            series: The series id.
            start, end: The range (ms); both are needed.
            step_ms: The distance between the times (0: for start alone).
            method: "previous" (the last reading holds), "nearest" (the
                earlier of two equally near), "linear" (the line between the
                readings on either side), "pchip" (a smooth curve that never
                leaves the range of the two readings around it) or "akima" (a
                smooth curve that follows bends more closely and may
                overshoot).
            max_gap_ms: Null where the readings are more than this far apart
                ("previous" and "nearest": the reading from the time); 0 for
                any distance.
            order: "asc" (oldest first) or "desc" (newest first).
            limit: At most this many times, nulls included; None for all.
            approximate: Allow the answer over summarized old data.
            numpy: As for query_values().

        Returns:
            (timestamps, values), as query_values() returns them, with every
            time of the grid: null before the first reading, after the last one
            (except "previous" and "nearest") and beside a null reading. The
            series' own type for "previous" and "nearest", else float64.

        Raises:
            TsdbError: ERR_INVALID for a negative step, for "linear", "pchip"
                and "akima" on a bool or state series, and on a server before
                protocol version 18; ERR_TOO_MANY_BUCKETS above 4 Mi times.
        """
    def time_weighted_average(
        self,
        series: int,
        *,
        start: _Timestamp | None = None,
        end: _Timestamp | None = None,
        every: _Duration | None = None,
        unit: _Unit | None = None,
        count: int = 1,
        timezone: _TimeZone | None = None,
        bounds: _Timestamps | None = None,
        interpolation: _TwaMethod = "step",
        max_gap: _Duration | None = None,
        newest_first: bool = False,
        limit: int | None = None,
    ) -> TwaBuckets:
        """Readable time-weighted average query accepting ``datetime``/``timedelta`` or epoch milliseconds.

        Example::

            hourly = client.time_weighted_average(
                flow,
                start=start_dt,
                end=end_dt,
                every=timedelta(hours=1),
                interpolation="linear",
                max_gap=timedelta(minutes=10),
            )
        """
    def aggregate(
        self,
        series: int,
        *,
        start: _Timestamp | None = None,
        end: _Timestamp | None = None,
        every: _Duration | None = None,
        unit: _Unit | None = None,
        count: int = 1,
        timezone: _TimeZone | None = None,
        bounds: _Timestamps | None = None,
        newest_first: bool = False,
        limit: int | None = None,
        filter: _ValueFilter | None = None,
    ) -> Buckets:
        """Readable aggregate (count/sum/min/max/average) query accepting ``datetime``/``timedelta`` or ms."""
    def spread(
        self,
        series: int,
        *,
        start: _Timestamp | None = None,
        end: _Timestamp | None = None,
        every: _Duration | None = None,
        unit: _Unit | None = None,
        count: int = 1,
        timezone: _TimeZone | None = None,
        bounds: _Timestamps | None = None,
        newest_first: bool = False,
        limit: int | None = None,
        filter: _ValueFilter | None = None,
    ) -> Buckets:
        """Readable spread (variance, standard deviation, range) query accepting ``datetime``/``timedelta`` or ms."""
    def first_last(
        self,
        series: int,
        *,
        start: _Timestamp | None = None,
        end: _Timestamp | None = None,
        every: _Duration | None = None,
        unit: _Unit | None = None,
        count: int = 1,
        timezone: _TimeZone | None = None,
        bounds: _Timestamps | None = None,
        newest_first: bool = False,
        limit: int | None = None,
        filter: _ValueFilter | None = None,
    ) -> Buckets:
        """Readable first and last values per bucket (candles, a counter's change):
        see query_first_last(). Accepts ``datetime``/``timedelta`` or ms.
        """
    def downsample(
        self,
        series: int,
        *,
        max_points: int = 1000,
        start: _Timestamp | None = None,
        end: _Timestamp | None = None,
        newest_first: bool = False,
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        numpy: bool | None = None,
    ) -> tuple[Any, Any]:
        """Readable LTTB downsampling query accepting ``datetime`` or epoch milliseconds."""
    def resample(
        self,
        series: int,
        *,
        every: _Duration,
        start: _Timestamp,
        end: _Timestamp,
        method: _ResampleMethod = "previous",
        max_gap: _Duration | None = None,
        newest_first: bool = False,
        limit: int | None = None,
        numpy: bool | None = None,
    ) -> tuple[Any, Any]:
        """Readable resampling onto a regular grid (see query_resample()), accepting
        ``datetime``/``timedelta`` or ms: ``every`` is the distance between the rows.
        """
    def points(
        self,
        series: int,
        *,
        start: _Timestamp | None = None,
        end: _Timestamp | None = None,
        newest_first: bool = False,
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        typed: bool = True,
        numpy: bool | None = None,
    ) -> tuple[Any, Any]:
        """Readable raw points query accepting ``datetime`` or epoch milliseconds."""
    def delete_range(self, series: int, start: int | None, end: int | None) -> None:
        """Deletes the rows of a series with start <= ts < end.

        A delete is a write like any other: a row inserted after it returned
        is kept. start and end are required; None is unbounded, so
        delete_range(id, None, None) deletes every row of the series.
        """
    def replace_range(
        self,
        series: int,
        start: int | None,
        end: int | None,
        ts: _Timestamps,
        values: _TypedValues,
        *,
        value_type: _ValueType | None = None,
    ) -> None:
        """Replaces the rows of a series with start <= ts < end by ts and values,
        atomically: a reader sees the old rows or the new ones, never a mix.

        Args:
            series: The series id.
            start, end: The range; None is unbounded.
            ts: Timestamps, ms since the epoch, each in the range.
            values: As for insert_series_values(); no rows make it a delete.
            value_type: The series' type. None asks the server once and
                remembers it.

        Raises:
            TsdbError: ERR_INVALID for a timestamp outside the range, a
                value_type other than the series', rows that do not fit in
                one request (256 MiB).
        """
    def set_retention(self, series: int, limit_ms: int) -> None:
        """Sets how long a series keeps its rows, in ms:
        rows older than the server's clock minus limit_ms disappear from
        queries at once and from disk as merges get to them. 0 keeps them.

        Raises:
            TsdbError: ERR_INVALID for a negative limit.
        """
    def set_retention_all(self, limit_ms: int) -> None:
        """Sets persistent default retention in ms for all existing and future series."""
    def set_retention_multi(self, series: Sequence[int], limit_ms: int) -> None:
        """Sets retention in ms on a list of specified series."""
    def retention(self, series: int) -> int:
        """Returns the retention limit of a series in ms, 0 for none."""
    def create_lossy_series(
        self,
        name: str,
        value_type: _ValueType,
        lossy: LossyConfig,
        path: str | None = None,
        unique_ts: bool = False,
    ) -> int:
        """Creates a series with opt-in error-bounded lossy compression (protocol 17).
        Standard series creation methods remain 100% lossless."""
    def create_lossy_series_history(
        self,
        name: str,
        value_type: _ValueType,
        history: Sequence[LossyConfig],
        path: str | None = None,
        unique_ts: bool = False,
    ) -> int:
        """Creates a series atomically with a full timestamp-ordered lossy history (protocol 17)."""
    def set_lossy(self, series: int, lossy: LossyConfig) -> int:
        """Changes an existing float series' lossy setting (protocol 17). Returns durable effective_from_ts."""
    def create_series_filtered(
        self,
        name: str,
        value_type: _ValueType,
        filter: LossyConfig,
        path: str | None = None,
        unique_ts: bool = False,
    ) -> int:
        """Creates a float32/float64 series declaring a client-side deadband or swinging-door filter (protocol 17)."""
    def declare_filter(self, series: int, config: LossyConfig) -> int:
        """Declares a client-side deadband or swinging-door filter on an existing float series (protocol 17).
        Returns the durable effective_from_ts."""
    def insert_series_filtered(
        self,
        series: int,
        filter: SeriesFilter,
        ts: _Timestamps,
        values: _TypedValues,
        *,
        value_type: _ValueType | None = None,
        flush: bool = False,
    ) -> int:
        """Filters a float32/float64 sequence through `filter` (optionally flushing the pending
        swinging-door sample at the end) and inserts the kept rows into `series`. Returns the row count sent."""
    def set_lossy_multi(self, series: Sequence[int], lossy: LossyConfig) -> list[int]:
        """Changes the lossy setting of multiple series in list order (protocol 17, W14)."""
    def series_lossy(self, series: int) -> LossyConfig:
        """Returns the active (newest) lossy configuration of a series (protocol 17)."""
    def series_lossy_history(self, series: int) -> list[LossyConfig]:
        """Returns the full timestamp-ordered lossy setting history of a series (protocol 17)."""
    def series_lossy_bound(self, series: int, start: int, end: int) -> LossyBound:
        """Returns the conservative upper error bound for `series` over `[start, end)` (protocol 17)."""
    def lossy_rule_add(
        self,
        selector: str,
        config: LossyConfig,
        *,
        volume: int = ...,
        existing: bool = False,
    ) -> int:
        """Adds a rule-based lossy default (protocol 17)."""
    def lossy_rule_drop(self, rule_id: int, *, volume: int = 0) -> None:
        """Drops an active lossy rule by id on `volume` (protocol 17)."""
    def lossy_rule_list(self, volume: int = ...) -> list[LossyRule]:
        """Lists active lossy rules on `volume` (default: all volumes) (protocol 17)."""
    def series_set_summary(self, series: int, policy: SummaryPolicy) -> None:
        """Sets or disables the age-based summary policy of `series` (protocol 17)."""
    def series_summary(self, series: int) -> SummaryPolicy:
        """Returns the active age-based summary policy of `series` (protocol 17)."""
    def summary_rule_add(
        self,
        selector: str,
        policy: SummaryPolicy,
        *,
        volume: int = ...,
        existing: bool = False,
    ) -> int:
        """Adds a rule-based age summary policy (`all`, `prefix:...`, `name:...`, or `glob:...`) (protocol 17)."""
    def summary_rule_drop(self, rule_id: int, *, volume: int = 0) -> None:
        """Drops an active summary rule by id on `volume` (protocol 17)."""
    def summary_rule_list(self, volume: int = ...) -> list[SummaryRule]:
        """Lists active summary rules on `volume` (default: all volumes) (protocol 17)."""
    def insert_series_exact(
        self,
        series: int,
        ts: _Timestamps,
        values: _TypedValues,
        value_type: _ValueType | None = None,
    ) -> None:
        """Inserts typed values into one series bypassing lossy rounding (TSDB_WRITE_EXACT, protocol 17)."""
    def replace_range_exact(
        self,
        series: int,
        start: int,
        end: int,
        ts: _Timestamps,
        values: _TypedValues,
        value_type: _ValueType | None = None,
    ) -> None:
        """Replaces `[start, end)` bypassing lossy rounding (TSDB_WRITE_EXACT, protocol 17)."""
    def commit(self) -> None:
        """Makes everything written so far durable on the server's disk."""
    def flush(self) -> None:
        """Commits, then writes the rows the server holds in memory to parts on disk."""
    def optimize(self) -> None:
        """Merges the parts of every partition into one (slow on big databases)."""
    def stats(self) -> Stats:
        """Returns database statistics (a Stats)."""
    def whoami(self) -> User:
        """The user this connection is logged in as, with its grants (a User);
        name "" with every right (superuser) on a server started with --no-auth."""
    def user_list(self) -> list[User]:
        """The users this one may see (a list of User): itself, and the users it
        manages (every user, for a superuser).

        Raises:
            TsdbError: ERR_DENIED on a server started with --no-auth (users are
                managed there with the offline `tsdb DIR user` verbs).
        """
    def user_create(self, name: str, password: str, *, superuser: bool = False, iterations: int | None = None) -> None:
        """Creates user name with password, a superuser if superuser.

        The password does not travel: the client sends its verifier (a fresh
        salt, StoredKey and ServerKey) computed with iterations of PBKDF2
        (None: SCRAM_ITERATIONS, 4096; at least 4096, at most 100,000,000).

        Raises:
            TsdbError: ERR_DENIED unless this user is a superuser or holds admin
                on a prefix that name starts with (only a superuser creates
                superusers), and on a --no-auth server; ERR_INVALID for a name
                that exists or that the server refuses; ERR_INVALID for
                iterations out of range.
            ValueError: password is not 1 to PASSWORD_MAX (1023) bytes without
                NUL (the rule of every client and the CLI).
        """
    def user_password(self, name: str, password: str, *, iterations: int | None = None) -> None:
        """Sets the password of user name (its own, or one of a user it manages),
        sent as user_create() sends it.

        Raises:
            TsdbError: As user_create(); ERR_DENIED also for a user holding a
                grant outside this one's admin selectors.
        """
    def user_drop(self, name: str) -> None:
        """Drops user name; its open connections are answered ERR_AUTH and closed.

        Raises:
            TsdbError: ERR_DENIED for a user this one does not manage, and for
                the last superuser.
        """
    def user_alter(self, name: str, *, superuser: bool) -> None:
        """Makes user name a superuser or takes that away (superusers only).

        Raises:
            TsdbError: ERR_DENIED unless this user is a superuser, and for
                taking it from the last superuser.
        """
    def grant(self, name: str, selector: str, rights: str | int) -> None:
        """Gives user name rights on the series selector matches. Grants only add.

        selector is written as the CLI writes it: "all", "prefix:P" (a byte
        prefix of the name: tenants end theirs in "/"), "name:N" or "glob:G"
        (* any run of bytes, ? one byte, \\ makes the next one literal). rights
        are names ("read,insert"; "write" is insert and delete) or RIGHT_* bits.
        Names are separated by commas, with spaces around them allowed, as
        tsdbd and the CLI read them; "none" and "0xHH" (bits a later server
        may name) read too, and the server refuses rights it cannot grant.

        Example:
            >>> c.grant("acme/ingest", "prefix:acme/", "insert")
            >>> c.grant("acme/dash", "glob:acme/*/temp", RIGHT_READ)

        Raises:
            ValueError: A selector or rights it cannot read.
            TsdbError: ERR_DENIED unless this user is a superuser or selector
                lies inside its own admin selectors and it manages name;
                ERR_INVALID for a selector the server refuses (a glob over 256
                bytes, a 65th glob grant).
        """
    def revoke(self, name: str, selector: str, rights: str | int) -> None:
        """Takes rights on selector from user name (the grant with exactly this
        selector), as grant() writes them.

        Raises:
            ValueError: A selector or rights it cannot read.
            TsdbError: As grant().
        """
    def series_stats(
        self,
        series: _SeriesIds,
        *,
        resident: bool = False,
        errors: Literal["raise", "status"] = "raise",
    ) -> list[SeriesStat]:
        """The storage numbers of series, computed by the server from the granule index and the memtables
        (tsdbd protocol 15).

        Args:
            series: Series ids: a list of ints, or a uint64 or int64 array. Any number: they go in
                requests of up to 65,536 (1,024 with resident=True).
            resident: Fill resident_bytes (bytes of the series' granules in the page cache now).
            errors: "raise" raises TsdbError (with .index and .code) for the first series that was NOTFOUND
                or DENIED (a denied series looks like a missing one); "status" returns every dict, whose
                "status" says which failed.

        Returns:
            One dict per series, in the order asked.

        Raises:
            TsdbError: A series failed (errors="raise"), or the whole request failed (a server below
                protocol 15, or one started with --no-stats, answers INVALID).
        """

    def tenant_stats(
        self,
        prefixes: Sequence[str] | None = None,
        *,
        volumes: bool = False,
        hot: int = 0,
        caller: bool = False,
    ) -> TenantStats:
        """The numbers of tenants (tsdbd protocol 15).

        A superuser, or a user with read on every series, sees every tenant; a tenant admin (admin on
        prefix:Q) the tenants whose prefix starts with Q. A tenant that may not be seen is a row with
        status ERR_DENIED, whether or not it exists.

        Args:
            prefixes: The tenants asked for ("" is the tenant "(none)"); None for every tenant the user
                may see.
            volumes: A row per volume after each tenant's summed row.
            hot: Hot-list entries per kind (reads, writes, bytes per row) on the summed row, at most 256.
            caller: The tenant's own request counters on the summed row.

        Raises:
            TsdbError: The request failed (a server below protocol 15, or one started with --no-stats,
                answers INVALID). A user who may see no tenant gets no rows when it names
                none, and a row with status DENIED for each tenant it names.
        """

    def latest(
        self,
        series: _SeriesIds,
        end: int | _Timestamps | None = None,
        *,
        with_nulls: bool = False,
        threads: int = 0,
        errors: Literal["raise", "status"] = "raise",
        numpy: bool | None = None,
    ) -> LatestMany:
        """The newest row of many series in one request (tsdbd protocol 14).

        The server answers a series from an in-memory table of each series' newest value, so the cost does
        not grow with the history; lists of more than 65,536 series go as several frames.

        Args:
            series: Series ids: a list of ints, or a uint64 or int64 array.
            end: Only rows before this timestamp (ms): one for every series, or a list or int64 array with
                one per series; None for no bound.
            with_nulls: Answer the newest row even when it is a null (then r[i] is (ts, None)); slower.
            threads: Threads the request uses at most; 0 for the server's --request-threads.
            errors: "raise" raises TsdbError (with .index and .result, the LatestMany) for the first series
                that was NOTFOUND or DENIED (a denied series looks like a missing one); "status" returns the
                LatestMany, whose .status tells which failed.
            numpy: As for query_values().

        Returns:
            LatestMany: r[i] is (ts, value), (ts, None) for a null, or None for a series without a row.
            r.ts, r.kind and r.status are columns; r.values a list.

        Raises:
            TsdbError: A series failed (errors="raise"), or the whole request failed (a server below
                protocol 14 answers INVALID).
        """

    def latest_by_name(
        self,
        names: Sequence[str],
        end: int | _Timestamps | None = None,
        *,
        with_nulls: bool = False,
        threads: int = 0,
        errors: Literal["raise", "status"] = "raise",
        numpy: bool | None = None,
    ) -> LatestMany:
        """As latest(), by name: the newest row of many series, asked by name (tsdbd protocol 14).

        The server answers a series from an in-memory table of each series' newest value, so the cost does
        not grow with the history; lists of more than 65,536 series go as several frames.

        Args:
            names: Series names: a list of str. A name is looked up once per connection.
            end: Only rows before this timestamp (ms): one for every series, or a list or int64 array with
                one per series; None for no bound.
            with_nulls: Answer the newest row even when it is a null (then r[i] is (ts, None)); slower.
            threads: Threads the request uses at most; 0 for the server's --request-threads.
            errors: "raise" raises TsdbError (with .index and .result, the LatestMany) for the first series
                that was NOTFOUND or DENIED (a denied series looks like a missing one); "status" returns the
                LatestMany, whose .status tells which failed.
            numpy: As for query_values().

        Returns:
            LatestMany: r[i] is (ts, value), (ts, None) for a null, or None for a series without a row.
            r.ts, r.kind and r.status are columns; r.values a list.

        Raises:
            TsdbError: A series failed (errors="raise"), or the whole request failed (a server below
                protocol 14 answers INVALID).
        """
    def query_values_multi(
        self,
        series: _SeriesIds,
        start: int | _Timestamps | None = None,
        end: int | _Timestamps | None = None,
        *,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        threads: int = 0,
        max_rows: int = 0,
        errors: Literal["raise", "status"] = "raise",
        numpy: bool | None = None,
    ) -> Many:
        """Reads the rows of many series in one request.

        The server reads the series in parallel, from one consistent point in
        time, and answers them in the order asked. Lists of more than 65,536
        series go as several requests.

        Args:
            series: Series ids: a list of ints, or a uint64 or int64 array.
            start: First timestamp to include (ms): one for every series, or a
                list or int64 array with one per series; None for no limit.
            end: Timestamp to stop before, like start.
            order: "asc" or "desc", for each series.
            limit: At most this many rows of each series; None for all.
            filter: Only rows whose value lies in (min, max), both inclusive and
                None for no bound, or equals one value; nulls and NaN never match.
                ints compare exactly (one beyond int64 as a double), a float makes both doubles.
            threads: Threads the request uses at most; 0 for the server's
                --request-threads (Db: the database's request_threads).
            max_rows: Rows of all series together, at most (ERR_TOO_MANY_BUCKETS
                past it); 0 for the server's --multi-max-rows (Db: no limit).
            errors: "raise" raises TsdbError (with .index and .result, the
                Many) for the first series that failed; "status" returns the
                Many, whose .status tells which failed.
            numpy: As for query_values().

        Returns:
            Many: r.ts and r.values hold every series' rows, r.offsets where
            each begins; r[i] is series i's (timestamps, values).

        Raises:
            TsdbError: A series failed (errors="raise"), the whole request
                failed.
        """
    def query_buckets_multi(
        self,
        series: _SeriesIds,
        start: int | _Timestamps | None = None,
        end: int | _Timestamps | None = None,
        interval_ms: int | _Timestamps | None = None,
        *,
        unit: _Unit | None = None,
        count: int = 1,
        timezone: _TimeZone | None = None,
        bounds: _Timestamps | None = None,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        threads: int = 0,
        max_rows: int = 0,
        errors: Literal["raise", "status"] = "raise",
        approximate: bool = False,
    ) -> Many:
        """Aggregates many series in one request.

        Each series is bucketed as query_agg() (interval_ms), query_group()
        (unit, count, timezone) or query_bounds() (bounds) would; with none of
        them every series gets one bucket over its range. For a zone other than
        UTC the client computes the local periods' bounds over all the series.

        Args:
            series, start, end, order, limit, threads, max_rows, errors: As for
                query_values_multi(); limit counts buckets.
            interval_ms: Bucket length in ms: one for all, or one per series.
            unit, count, timezone: Calendar periods, as for query_group().
            bounds: Bucket starts for every series, as for query_bounds().

        Returns:
            Many: r.buckets (a Buckets) holds every series' buckets, whose
            columns also read from r (r.counts, r.sum, ...); r[i] is series i's
            Buckets.

        Raises:
            TsdbError: As for query_values_multi().
            ValueError: More than one of interval_ms, unit and bounds.
        """
    def query_spread_multi(
        self,
        series: _SeriesIds,
        start: int | _Timestamps | None = None,
        end: int | _Timestamps | None = None,
        interval_ms: int | _Timestamps | None = None,
        *,
        unit: _Unit | None = None,
        count: int = 1,
        timezone: _TimeZone | None = None,
        bounds: _Timestamps | None = None,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        threads: int = 0,
        max_rows: int = 0,
        errors: Literal["raise", "status"] = "raise",
        approximate: bool = False,
    ) -> Many:
        """The spread aggregates (query_spread()) of many series in one request.

        Arguments and result as for query_buckets_multi(); the buckets have the
        spread columns (range, var_pop, ...).
        """
    def query_first_last_multi(
        self,
        series: _SeriesIds,
        start: int | _Timestamps | None = None,
        end: int | _Timestamps | None = None,
        interval_ms: int | _Timestamps | None = None,
        *,
        unit: _Unit | None = None,
        count: int = 1,
        timezone: _TimeZone | None = None,
        bounds: _Timestamps | None = None,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        threads: int = 0,
        max_rows: int = 0,
        errors: Literal["raise", "status"] = "raise",
        approximate: bool = False,
    ) -> Many:
        """The first and last values (query_first_last()) of many series in one
        request. Arguments and result as for query_buckets_multi().
        """
    def query_twa_multi(
        self,
        series: _SeriesIds,
        start: int | _Timestamps | None = None,
        end: int | _Timestamps | None = None,
        interval_ms: int | _Timestamps | None = None,
        *,
        unit: _Unit | None = None,
        count: int = 1,
        timezone: _TimeZone | None = None,
        bounds: _Timestamps | None = None,
        method: _TwaMethod = "step",
        max_gap_ms: int = 0,
        order: _Order = "asc",
        limit: int | None = None,
        threads: int = 0,
        max_rows: int = 0,
        errors: Literal["raise", "status"] = "raise",
        approximate: bool = False,
    ) -> Many:
        """Time-weighted averages (query_twa()) of many series in one request.

        Arguments as for query_buckets_multi(), with method and max_gap_ms as
        for query_twa(). r.buckets is a TwaBuckets; r[i] is series i's.
        """
    def query_lttb_multi(
        self,
        series: _SeriesIds,
        threshold: int,
        start: int | _Timestamps | None = None,
        end: int | _Timestamps | None = None,
        *,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        threads: int = 0,
        max_rows: int = 0,
        errors: Literal["raise", "status"] = "raise",
        numpy: bool | None = None,
    ) -> Many:
        """Downsamples many series with LTTB (query_lttb()) in one request.

        Arguments and result as for query_values_multi(), with threshold as for
        query_lttb().
        """
    def query_resample_multi(
        self,
        series: _SeriesIds,
        start: int | _Timestamps,
        end: int | _Timestamps,
        step_ms: int,
        *,
        method: _ResampleMethod = "previous",
        max_gap_ms: int = 0,
        order: _Order = "asc",
        limit: int | None = None,
        threads: int = 0,
        max_rows: int = 0,
        errors: Literal["raise", "status"] = "raise",
        approximate: bool = False,
        numpy: bool | None = None,
    ) -> Many:
        """Many series on one regular grid (query_resample()) in one request.

        Arguments and result as for query_values_multi(), with step_ms, method
        and max_gap_ms as for query_resample().
        """
    def last_query_stats(self) -> QueryStats:
        """Returns what the server did for this connection's previous query (a QueryStats).

        Rows covered, decompressed or answered from block statistics, bytes
        and time. All zero before the first query.
        """


@final
class Pool:
    """A pool of connections to tsdbd for batch calls that use them all at once.

    One call runs many queries (or inserts) spread over the connections, in
    parallel and with the GIL released, so a single Python thread can keep
    the server's cores busy. Use it as a context manager or call close().

    Args:
        host: Server name or address.
        port: Server port.
        connections: Number of connections (default: the number of CPUs here).
        timeout: Seconds for the connect and every later read or write, as in
            Client; None waits forever after a 10 s connect.
        keepalive: TCP keepalive, as in Client.
        user, password, password_file, require_auth: The login, as in Client;
            every connection logs in, a replacement too.
        retry: Seconds one request may be retried on UNAVAILABLE or MOVED, as in Client (30 by default; 0 for
            none). The exceptions of a Pool's batch calls carry their class but not the reply's body.

    A connection that breaks (an I/O error or a timeout) is replaced by a new
    one before its next query, and so is every other connection made before
    it broke (after a server restart all of them are dead). A query whose
    connection broke runs once more on a new connection; an insert does not
    (the server may have applied it), so after a restart one insert_many()
    can fail with ERR_IO and the next works. Errors of batch calls name the
    lowest failing entry (TsdbError.index), as Db's do. A Pool has no
    last_query_stats(); a Client has.

    Raises:
        TsdbError: A connection failed.
        ValueError: connections is 0 or timeout is not positive.
    """

    def __new__(
        cls,
        host: str = "127.0.0.1",
        port: int = 7070,
        connections: int | None = None,
        *,
        timeout: float | None = None,
        keepalive: bool = True,
        user: str | None = None,
        password: str | None = None,
        password_file: str | os.PathLike[str] | None = None,
        require_auth: bool = False,
        retry: float = 30.0,
        tls: bool = False,
        ca_file: str | os.PathLike[str] | None = None,
        ca_pem: bytes | None = None,
        cert_file: str | os.PathLike[str] | None = None,
        key_file: str | os.PathLike[str] | None = None,
        cert_pem: bytes | None = None,
        key_pem: bytes | None = None,
        sni_host: str | None = None,
        tls_verify: bool = True,
        tls_insecure: bool = False,
    ) -> Pool: ...
    @property
    def connections(self) -> int:
        """Number of connections."""
    def close(self) -> None:
        """Closes every connection; later calls raise TsdbError (ERR_IO)."""
    def __enter__(self) -> Pool:
        """Returns the pool itself, to use in a with statement."""
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> bool:
        """Closes the pool at the end of a with block."""
    def query_raw_many(
        self,
        series: _SeriesIds,
        start: int | _Timestamps | None = None,
        end: int | _Timestamps | None = None,
        *,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
    ) -> list[tuple[Any, Any]]:
        """Runs many raw float32 queries over the connections at once.

        Takes and returns what Db.query_raw_many() does: series (one id per
        query), start and end (None, one timestamp, or one per query), order,
        limit; a list of (timestamps, values) numpy arrays, one per query.
        Needs numpy (ImportError without it).

        Raises:
            TsdbError: The lowest failing query's error; its index attribute is
                that query's position, and every query below it succeeded.
        """
    def query_agg_many(
        self,
        series: _SeriesIds,
        start: int | _Timestamps | None = None,
        end: int | _Timestamps | None = None,
        interval_ms: int | _Timestamps | None = None,
    ) -> BucketsMany:
        """Runs many aggregate queries over the connections at once.

        As Db.query_agg_many(): a bucket length for every query or one per
        query (0: one bucket for the range); returns a BucketsMany (lists
        instead of numpy columns without numpy).

        Raises:
            TsdbError: The lowest failing query's error; its index attribute is
                that query's position, and every query below it succeeded.
        """
    def insert_many(
        self, batches: Sequence[tuple[int | _SeriesIds, _Timestamps, _TypedValues]], *, value_type: _ValueType | None = None
    ) -> None:
        """Runs many inserts over the connections at once.

        As Db.insert_many(): a list of (series, ts, values) tuples, each all or
        nothing on its own; inserts that share a series run in list order (on
        one connection); without value_type each takes its series' type.

        Raises:
            TsdbError: The lowest failing insert's error, with its index; every
                insert below it was committed, later ones may have been (errors
                found before inserting, as in Db.insert_many(), insert nothing).
                An insert whose connection broke is not retried.
        """
    def series_stats(
        self,
        series: _SeriesIds,
        *,
        resident: bool = False,
        errors: Literal["raise", "status"] = "raise",
    ) -> list[SeriesStat]:
        """As Client.series_stats() (on one of the connections)."""

    def tenant_stats(
        self,
        prefixes: Sequence[str] | None = None,
        *,
        volumes: bool = False,
        hot: int = 0,
        caller: bool = False,
    ) -> TenantStats:
        """As Client.tenant_stats() (on one of the connections)."""

    def latest(
        self,
        series: _SeriesIds,
        end: int | _Timestamps | None = None,
        *,
        with_nulls: bool = False,
        threads: int = 0,
        errors: Literal["raise", "status"] = "raise",
        numpy: bool | None = None,
    ) -> LatestMany:
        """As Client.latest() (on one of the connections)."""

    def latest_by_name(
        self,
        names: Sequence[str],
        end: int | _Timestamps | None = None,
        *,
        with_nulls: bool = False,
        threads: int = 0,
        errors: Literal["raise", "status"] = "raise",
        numpy: bool | None = None,
    ) -> LatestMany:
        """As Client.latest_by_name() (on one of the connections)."""
    def query_values_multi(
        self,
        series: _SeriesIds,
        start: int | _Timestamps | None = None,
        end: int | _Timestamps | None = None,
        *,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        threads: int = 0,
        max_rows: int = 0,
        errors: Literal["raise", "status"] = "raise",
        numpy: bool | None = None,
    ) -> Many:
        """As Client.query_values_multi() (on one of the connections)."""
    def query_buckets_multi(
        self,
        series: _SeriesIds,
        start: int | _Timestamps | None = None,
        end: int | _Timestamps | None = None,
        interval_ms: int | _Timestamps | None = None,
        *,
        unit: _Unit | None = None,
        count: int = 1,
        timezone: _TimeZone | None = None,
        bounds: _Timestamps | None = None,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        threads: int = 0,
        max_rows: int = 0,
        errors: Literal["raise", "status"] = "raise",
        approximate: bool = False,
    ) -> Many:
        """As Client.query_buckets_multi() (on one of the connections)."""
    def query_spread_multi(
        self,
        series: _SeriesIds,
        start: int | _Timestamps | None = None,
        end: int | _Timestamps | None = None,
        interval_ms: int | _Timestamps | None = None,
        *,
        unit: _Unit | None = None,
        count: int = 1,
        timezone: _TimeZone | None = None,
        bounds: _Timestamps | None = None,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        threads: int = 0,
        max_rows: int = 0,
        errors: Literal["raise", "status"] = "raise",
        approximate: bool = False,
    ) -> Many:
        """As Client.query_spread_multi() (on one of the connections)."""
    def query_first_last_multi(
        self,
        series: _SeriesIds,
        start: int | _Timestamps | None = None,
        end: int | _Timestamps | None = None,
        interval_ms: int | _Timestamps | None = None,
        *,
        unit: _Unit | None = None,
        count: int = 1,
        timezone: _TimeZone | None = None,
        bounds: _Timestamps | None = None,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        threads: int = 0,
        max_rows: int = 0,
        errors: Literal["raise", "status"] = "raise",
        approximate: bool = False,
    ) -> Many:
        """As Client.query_first_last_multi() (on one of the connections)."""
    def query_twa_multi(
        self,
        series: _SeriesIds,
        start: int | _Timestamps | None = None,
        end: int | _Timestamps | None = None,
        interval_ms: int | _Timestamps | None = None,
        *,
        unit: _Unit | None = None,
        count: int = 1,
        timezone: _TimeZone | None = None,
        bounds: _Timestamps | None = None,
        method: _TwaMethod = "step",
        max_gap_ms: int = 0,
        order: _Order = "asc",
        limit: int | None = None,
        threads: int = 0,
        max_rows: int = 0,
        errors: Literal["raise", "status"] = "raise",
        approximate: bool = False,
    ) -> Many:
        """As Client.query_twa_multi() (on one of the connections)."""
    def query_lttb_multi(
        self,
        series: _SeriesIds,
        threshold: int,
        start: int | _Timestamps | None = None,
        end: int | _Timestamps | None = None,
        *,
        order: _Order = "asc",
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        threads: int = 0,
        max_rows: int = 0,
        errors: Literal["raise", "status"] = "raise",
        numpy: bool | None = None,
    ) -> Many:
        """As Client.query_lttb_multi() (on one of the connections)."""
    def query_resample_multi(
        self,
        series: _SeriesIds,
        start: int | _Timestamps,
        end: int | _Timestamps,
        step_ms: int,
        *,
        method: _ResampleMethod = "previous",
        max_gap_ms: int = 0,
        order: _Order = "asc",
        limit: int | None = None,
        threads: int = 0,
        max_rows: int = 0,
        errors: Literal["raise", "status"] = "raise",
        approximate: bool = False,
        numpy: bool | None = None,
    ) -> Many:
        """As Client.query_resample_multi() (on one of the connections)."""

@final
class ClusterClient:
    """Thread-safe, cluster-aware smart-routing client with background topology refresh and automatic reconnect.

    Routes requests directly to each volume's owning leader using cached `TOPOLOGY` state and per-node
    connection pools. Refreshes topology in the background periodically (`topology_refresh_s`) and reactively
    on any `MOVED`, `UNAVAILABLE`, or disconnect. Releases the GIL during all network operations.
    """

    def __new__(
        cls,
        nodes: str,
        *,
        connections_per_node: int = 4,
        topology_refresh_s: float = 30.0,
        timeout: float | None = None,
        user: str | None = None,
        password: str | None = None,
        password_file: str | os.PathLike[str] | None = None,
        require_auth: bool = False,
        retry: float = 30.0,
        compression: int = DEFAULT_COMPRESSION,
        tls: bool = False,
        ca_file: str | os.PathLike[str] | None = None,
        ca_pem: bytes | None = None,
        cert_file: str | os.PathLike[str] | None = None,
        key_file: str | os.PathLike[str] | None = None,
        cert_pem: bytes | None = None,
        key_pem: bytes | None = None,
        sni_host: str | None = None,
        tls_verify: bool = True,
        tls_insecure: bool = False,
    ) -> ClusterClient: ...
    def close(self) -> None:
        """Stops the background topology refresh thread and closes all pooled connections."""
    def __enter__(self) -> ClusterClient:
        """Returns the cluster client itself, to use in a with statement."""
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> bool:
        """Closes the cluster client at the end of a with block."""
    def topology(self) -> dict[str, Any]:
        """Returns the cached cluster topology dict without issuing a network request."""
    def refresh_topology(self) -> dict[str, Any]:
        """Forces an immediate topology refresh from the cluster and returns the updated topology dict."""
    @property
    def topology_generation(self) -> int:
        """Current cached topology generation number."""
    @property
    def refresh_count(self) -> int:
        """Number of completed topology refreshes since connect (initial + periodic + reactive)."""
    def route_for_series(self, series: int) -> str | None:
        """Returns the cached leader node address for `series`, or None if unknown."""
    def route_for_volume(self, volume: int) -> str | None:
        """Returns the cached leader node address for `volume`, or None if unknown."""
    def series(self, name: str) -> int:
        """Creates or looks up a float32 series."""
    def series_lookup(self, name: str) -> int:
        """Looks up an existing series by name."""
    def series_at(self, name: str, path: str) -> int:
        """Creates or looks up a float32 series in volume `path`, routed directly to its leader."""
    def series_create(
        self,
        name: str,
        value_type: _ValueType = "float32",
        path: str | None = None,
        unique_ts: bool = False,
    ) -> int:
        """Creates or looks up a typed series, routed directly to its volume leader if `path` is known."""
    def series_name(self, series: int) -> str:
        """Returns the name of `series`, routed directly to its volume leader."""
    def series_type(self, series: int) -> str:
        """Returns the value type name of `series`."""
    def series_flags(self, series: int) -> int:
        """Returns the immutable series flags of `series`, routed directly to its volume leader."""
    def series_list(self, prefix: str = "", limit: int = 0, cursor: int = 0) -> dict[str, Any]:
        """Lists series matching `prefix` on a cluster node."""
    def counter_create(self, name: str, path: str | None = None) -> int:
        """Creates or opens a fast persistent counter series ("counter")."""
    def counter_add(self, series: int, ts: int, delta: int = 1) -> None:
        """Adds `delta` (default 1) to counter `series` at timestamp `ts`, routed to its volume leader."""
    def counter_increment(self, series: int, ts: int) -> None:
        """Increments counter `series` by +1 at timestamp `ts`, routed to its volume leader."""
    def counter_add_batch(self, series: int, ts: _Timestamps, deltas: _Timestamps) -> None:
        """Adds a batch of `deltas` to counter `series` at timestamps `ts`, routed to its volume leader."""
    def counter_total(self, series: int, start: int | None = None, end: int | None = None) -> int:
        """Returns the clamped int64 range total of counter `series` in `[start, end)`, or 0 if empty."""
    def insert_series(self, series: int, ts: _Timestamps, values: _TypedValues, *, value_type: _ValueType | None = None) -> None:
        """Inserts rows into one series, routed directly to its volume leader."""
    def insert(self, series: _SeriesIds, ts: _Timestamps, values: _TypedValues, *, value_type: _ValueType | None = None) -> None:
        """Inserts rows into many series, automatically grouping multi-volume rows by volume leader (not atomic across volumes)."""
    def query_raw(self, series: int, start: int | None = None, end: int | None = None, *, order: _Order = "asc", limit: int | None = None, filter: _ValueFilter | None = None, numpy: bool | None = None) -> tuple[Any, Any]:
        """Queries float32 rows directly from `series`'s volume leader."""
    def query_values(self, series: int, start: int | None = None, end: int | None = None, *, order: _Order = "asc", limit: int | None = None, filter: _ValueFilter | None = None, numpy: bool | None = None) -> tuple[Any, Any]:
        """Queries typed rows (with nulls) directly from `series`'s volume leader."""
    def query_agg(self, series: int, start: int | None = None, end: int | None = None, interval_ms: int = 0) -> Buckets:
        """Queries aggregated buckets directly from `series`'s volume leader."""
    def time_weighted_average(
        self,
        series: int,
        *,
        start: _Timestamp | None = None,
        end: _Timestamp | None = None,
        every: _Duration | None = None,
        unit: _Unit | None = None,
        count: int = 1,
        timezone: _TimeZone | None = None,
        bounds: _Timestamps | None = None,
        interpolation: _TwaMethod = "step",
        max_gap: _Duration | None = None,
        newest_first: bool = False,
        limit: int | None = None,
    ) -> TwaBuckets:
        """Readable time-weighted average query routed directly to `series`'s volume leader."""
    def aggregate(
        self,
        series: int,
        *,
        start: _Timestamp | None = None,
        end: _Timestamp | None = None,
        every: _Duration | None = None,
        unit: _Unit | None = None,
        count: int = 1,
        timezone: _TimeZone | None = None,
        bounds: _Timestamps | None = None,
        newest_first: bool = False,
        limit: int | None = None,
        filter: _ValueFilter | None = None,
    ) -> Buckets:
        """Readable aggregate query routed directly to `series`'s volume leader."""
    def spread(
        self,
        series: int,
        *,
        start: _Timestamp | None = None,
        end: _Timestamp | None = None,
        every: _Duration | None = None,
        unit: _Unit | None = None,
        count: int = 1,
        timezone: _TimeZone | None = None,
        bounds: _Timestamps | None = None,
        newest_first: bool = False,
        limit: int | None = None,
        filter: _ValueFilter | None = None,
    ) -> Buckets:
        """Readable spread query routed directly to `series`'s volume leader."""
    def first_last(
        self,
        series: int,
        *,
        start: _Timestamp | None = None,
        end: _Timestamp | None = None,
        every: _Duration | None = None,
        unit: _Unit | None = None,
        count: int = 1,
        timezone: _TimeZone | None = None,
        bounds: _Timestamps | None = None,
        newest_first: bool = False,
        limit: int | None = None,
        filter: _ValueFilter | None = None,
    ) -> Buckets:
        """Readable first and last values per bucket (candles, a counter's change):
        see query_first_last(). Accepts ``datetime``/``timedelta`` or ms.
        """
    def downsample(
        self,
        series: int,
        *,
        max_points: int = 1000,
        start: _Timestamp | None = None,
        end: _Timestamp | None = None,
        newest_first: bool = False,
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        numpy: bool | None = None,
    ) -> tuple[Any, Any]:
        """Readable LTTB downsampling query routed directly to `series`'s volume leader."""
    def resample(
        self,
        series: int,
        *,
        every: _Duration,
        start: _Timestamp,
        end: _Timestamp,
        method: _ResampleMethod = "previous",
        max_gap: _Duration | None = None,
        newest_first: bool = False,
        limit: int | None = None,
        numpy: bool | None = None,
    ) -> tuple[Any, Any]:
        """Readable resampling onto a regular grid (see query_resample()), accepting
        ``datetime``/``timedelta`` or ms: ``every`` is the distance between the rows.
        """
    def points(
        self,
        series: int,
        *,
        start: _Timestamp | None = None,
        end: _Timestamp | None = None,
        newest_first: bool = False,
        limit: int | None = None,
        filter: _ValueFilter | None = None,
        typed: bool = True,
        numpy: bool | None = None,
    ) -> tuple[Any, Any]:
        """Readable raw points query routed directly to `series`'s volume leader."""
    def delete_range(self, series: int, start: int | None = None, end: int | None = None) -> None:
        """Deletes `[start, end)` from `series`, routed directly to its volume leader."""
    def set_retention(self, series: int, limit_ms: int) -> None:
        """Sets retention on `series`, routed directly to its volume leader."""
    def set_retention_all(self, limit_ms: int) -> None:
        """Sets persistent default retention for all existing and future series across the cluster."""
    def set_retention_multi(self, series: Sequence[int], limit_ms: int) -> None:
        """Sets retention on a list of specified series, grouped by volume."""
    def retention(self, series: int) -> int:
        """Gets retention on `series`, routed directly to its volume leader."""
    def create_lossy_series(
        self,
        name: str,
        value_type: _ValueType,
        lossy: LossyConfig,
        path: str | None = None,
        unique_ts: bool = False,
    ) -> int:
        """Creates a series with opt-in lossy compression, routed to `path`'s leader (protocol 17)."""
    def create_lossy_series_history(
        self,
        name: str,
        value_type: _ValueType,
        history: Sequence[LossyConfig],
        path: str | None = None,
        unique_ts: bool = False,
    ) -> int:
        """Creates a series atomically with a full timestamp-ordered lossy history, routed to `path`'s leader (protocol 17)."""
    def set_lossy(self, series: int, lossy: LossyConfig) -> int:
        """Changes an existing float series' lossy setting, routed to its volume leader (protocol 17)."""
    def create_series_filtered(
        self,
        name: str,
        value_type: _ValueType,
        filter: LossyConfig,
        path: str | None = None,
        unique_ts: bool = False,
    ) -> int:
        """Creates a float32/float64 series declaring a client-side deadband or swinging-door filter,
        routed to `path`'s leader (protocol 17)."""
    def declare_filter(self, series: int, config: LossyConfig) -> int:
        """Declares a client-side deadband or swinging-door filter on an existing float series,
        routed to its volume leader (protocol 17). Returns durable effective_from_ts."""
    def insert_series_filtered(
        self,
        series: int,
        filter: SeriesFilter,
        ts: _Timestamps,
        values: _TypedValues,
        *,
        value_type: _ValueType | None = None,
        flush: bool = False,
    ) -> int:
        """Filters a float32/float64 sequence through `filter` (optionally flushing the pending
        swinging-door sample at the end) and inserts the kept rows into `series`. Returns the row count sent."""
    def set_lossy_multi(self, series: Sequence[int], lossy: LossyConfig) -> list[int]:
        """Changes the lossy setting of multiple series across cluster volumes (protocol 17, W14)."""
    def series_lossy(self, series: int) -> LossyConfig:
        """Gets the active lossy configuration of `series` (protocol 17)."""
    def series_lossy_history(self, series: int) -> list[LossyConfig]:
        """Gets the full lossy setting history of `series` (protocol 17)."""
    def series_lossy_bound(self, series: int, start: int, end: int) -> LossyBound:
        """Gets the conservative error bound for `series` over `[start, end)` (protocol 17)."""
    def lossy_rule_add(
        self,
        selector: str,
        config: LossyConfig,
        *,
        volume: int = ...,
        existing: bool = False,
    ) -> int:
        """Adds a rule-based lossy default (protocol 17)."""
    def lossy_rule_drop(self, rule_id: int, *, volume: int = 0) -> None:
        """Drops an active lossy rule by id on `volume` (protocol 17)."""
    def lossy_rule_list(self, volume: int = ...) -> list[LossyRule]:
        """Lists active lossy rules on `volume` (default: all volumes) (protocol 17)."""
    def series_set_summary(self, series: int, policy: SummaryPolicy) -> None:
        """Sets or disables the age-based summary policy of `series`, routed to its volume leader (protocol 17)."""
    def series_summary(self, series: int) -> SummaryPolicy:
        """Returns the active age-based summary policy of `series`, routed to its volume leader (protocol 17)."""
    def summary_rule_add(
        self,
        selector: str,
        policy: SummaryPolicy,
        *,
        volume: int = ...,
        existing: bool = False,
    ) -> int:
        """Adds a rule-based age summary policy (`all`, `prefix:...`, `name:...`, or `glob:...`) (protocol 17)."""
    def summary_rule_drop(self, rule_id: int, *, volume: int = 0) -> None:
        """Drops an active summary rule by id on `volume` (protocol 17)."""
    def summary_rule_list(self, volume: int = ...) -> list[SummaryRule]:
        """Lists active summary rules on `volume` (default: all volumes) (protocol 17)."""
    def insert_series_exact(
        self,
        series: int,
        ts: _Timestamps,
        values: _TypedValues,
        value_type: _ValueType | None = None,
    ) -> None:
        """Inserts typed values into one series bypassing lossy rounding (TSDB_WRITE_EXACT, protocol 17)."""
    def replace_range_exact(
        self,
        series: int,
        start: int,
        end: int,
        ts: _Timestamps,
        values: _TypedValues,
        value_type: _ValueType | None = None,
    ) -> None:
        """Replaces `[start, end)` bypassing lossy rounding (TSDB_WRITE_EXACT, protocol 17)."""

@final
class Spool:
    """Opt-in store-and-forward offline write queue (`spool`) backed by a bounded in-memory ring and a
    CRC32C-framed local disk spool directory.

    Writes append without blocking on the network and spill in FIFO order to `spool_dir`, then drain in order
    on reconnect (resolving series names on every fresh connection without relying on stale session state).
    Releases the GIL during all disk/blocking/network operations.
    """

    def __new__(
        cls,
        nodes: str,
        spool_dir: str | os.PathLike[str],
        *,
        max_bytes: int = 67108864,
        mem_bytes: int | None = None,
        segment_bytes: int | None = None,
        full_policy: Literal["drop_oldest", "block"] = "drop_oldest",
        fsync: bool = False,
        initial_backoff_s: float = 0.1,
        max_backoff_s: float = 10.0,
        retry: float = 2.0,
        compression: int = DEFAULT_COMPRESSION,
        timeout: float | None = None,
        user: str | None = None,
        password: str | None = None,
        password_file: str | os.PathLike[str] | None = None,
        require_auth: bool = False,
        tls: bool = False,
        ca_file: str | os.PathLike[str] | None = None,
        ca_pem: bytes | None = None,
        cert_file: str | os.PathLike[str] | None = None,
        key_file: str | os.PathLike[str] | None = None,
        cert_pem: bytes | None = None,
        key_pem: bytes | None = None,
        sni_host: str | None = None,
        tls_verify: bool = True,
        tls_insecure: bool = False,
    ) -> Spool: ...
    def set_filter(self, series: str, config: LossyConfig | None) -> None:
        """Configures (or clears with None) a client-side deadband or swinging-door filter for `series`.

        Filter state and declarations live in memory per Spool instance; pending swinging-door points
        are held in memory until flush() or close() (so fsync=True with mem_bytes=0 only guarantees
        emitted points are crash-durable). Declaring on the server requires the retention right and
        protocol >= 17; if declaration fails, the error is recorded in stats()["last_error"] without
        discarding rows. Clearing with None retains the last declaration for queued frames."""
    def write(
        self,
        series: str,
        ts: _Timestamps,
        values: _TypedValues,
        *,
        value_type: _ValueType = "float32",
        path: str | None = None,
    ) -> None:
        """Enqueues rows for `series` into the spool without blocking on the network."""
    def write_counter(
        self,
        series: str,
        ts: _Timestamps,
        deltas: _Timestamps,
        *,
        path: str | None = None,
    ) -> None:
        """Enqueues counter deltas ("counter") for `series` into the spool without blocking on the network."""
    def flush(self, timeout: float | None = None) -> None:
        """Waits until all records enqueued before this call have been acknowledged by the server (or dropped/rejected).

        On success the acknowledged records are behind a durable cursor: a power loss does not send them again. A
        flush that meets a close raises TsdbError (stopped); the close writes the cursor."""
    def stats(self) -> dict[str, Any]:
        """Returns a snapshot dict of the spool's queue depth, counters, and connection state.

        "failed" is True once a write or fsync of the spool's files failed: the spool then refuses writes and
        acknowledges nothing more until it is reopened (a retried fsync proves nothing)."""
    def close(self) -> None:
        """Stops accepting new writes, spills any in-memory ring records to disk with fsync, and stops the drainer.

        Raises:
            TsdbError: A write or fsync of the spool failed, before or during the close (ERR_IO): records still
                queued may not be on disk."""
    def __enter__(self) -> Spool:
        """Returns the spool itself, to use in a with statement."""
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> bool:
        """Closes the spool at the end of a with block."""
