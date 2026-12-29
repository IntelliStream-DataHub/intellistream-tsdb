// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.net.StandardSocketOptions;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import jdk.net.ExtendedSocketOptions;

/**
 * A connection to {@code tsdbd}.
 *
 * <pre>{@code
 * try (TsdbClient c = TsdbClient.connect("127.0.0.1", 7070)) {
 *     long id = c.series("pump7.flow");                             // get or create
 *     c.insert(id, timestamps, values);                             // long[] ms, float[] values
 *     Points newest = c.queryPoints(id, Long.MIN_VALUE, Long.MAX_VALUE, Order.DESC, 10);
 *     List<Bucket> perMinute = c.queryAgg(id, start, end, 60_000);
 *     List<Bucket> perDay = c.queryGroup(id, start, end, Group.of(Unit.DAY).in("Europe/Oslo"));
 * }
 * }</pre>
 *
 * <p><b>Threads.</b> A client is one TCP connection and is <em>not</em> thread safe: use it from one thread at a
 * time, and open one client per thread for concurrency. The server runs the requests of different connections in
 * parallel, and those of one connection in order.
 *
 * <p><b>Pipelining.</b> {@link #insertAsync(long, long[], float[])} sends an insert without waiting for its
 * acknowledgement; {@link #await()} collects the acknowledgements and throws the first error among them. Because
 * the server applies a connection's requests in order, pipelined inserts keep "last write wins". Every other call
 * first collects outstanding acknowledgements, and throws the first error among them instead of sending its own
 * request. At most {@value #MAX_IN_FLIGHT} insert frames are outstanding: past that, {@code insertAsync} reads the
 * oldest acknowledgement before sending, which bounds the memory the server spends on queued requests.
 *
 * <p><b>Compression.</b> Inserts travel packed and zstd compressed (level -1 by default), as with the C client;
 * see {@link #setCompression(int)}. {@link #bytesSent()} counts what goes on the wire.
 *
 * <p><b>Errors.</b> Every request either succeeds or throws {@link TsdbException}. A status from the server (such
 * as {@link Status#ERR_NOTFOUND}) leaves the connection usable. A connection failure, a malformed reply, or an
 * interrupt of the calling thread during I/O closes the connection: later calls throw {@link Status#ERR_IO}.
 * Arguments the protocol cannot carry (mismatched array lengths, names over 65535 UTF-8 bytes, negative limits)
 * throw {@link IllegalArgumentException} without contacting the server.
 *
 * <p><b>Value types.</b> A series has one {@link ValueType}, chosen when it is created: float32 (the type of
 * {@link #series(String)}), float64, int64, bool or state, and any value may be null. The float32 methods
 * ({@link #insert(long, long[], float[])}, {@link #queryPoints(long, long, long)}, {@link #queryRaw}) take and return
 * {@code float[]} and work on float32 series only; {@link #insertSeriesValues}, {@link #insertValues} and
 * {@link #queryValues} carry a {@link Column} of any type with its nulls.
 * {@link #queryAgg} and {@link #queryGroup} work on every type.
 *
 * <p><b>Time zones.</b> The server groups by UTC only. For local days, weeks, months, quarters
 * and years, {@link #queryGroup} computes the UTC instant each local period begins, with the JDK's time zone data,
 * and asks for buckets that begin there ({@link #queryBounds}).
 *
 * <p><b>Login.</b> A server started without {@code --no-auth} requires a login: connect with
 * {@link #connect(String, int, ConnectOptions)} and a user and password (SCRAM-SHA-256; the password never travels).
 * The user's grants decide what it may do: a request on a series it holds no right for fails with
 * {@link Status#ERR_DENIED}, which leaves the connection usable. {@link #whoami()}, {@link #userList()},
 * {@link #userCreate}, {@link #grant} and the other user calls manage users from a client.
 *
 * <p><b>Versions.</b> The client speaks protocol 17 (minimum protocol 16 with login) and refuses to connect to a server that answers HELLO
 * with a lower version: {@link TsdbException} with {@link Status#ERR_INVALID}.
 *
 * <p><b>Numbers.</b> Series ids are unsigned 64-bit integers carried in a {@code long} (compare them with
 * {@link Long#compareUnsigned}); {@code -1L}, all ones, is reserved and refused with
 * {@link IllegalArgumentException}. State codes are unsigned 32-bit integers carried in an {@code int}.
 * Timestamps are milliseconds since the Unix epoch. Time ranges are half open, {@code [start, end)}; use
 * {@link Long#MIN_VALUE} and {@link Long#MAX_VALUE} for "everything".
 */
public final class TsdbClient implements AutoCloseable {
    /** The port {@code tsdbd} listens on by default. */
    public static final int DEFAULT_PORT = Protocol.DEFAULT_PORT;

    /** Series creation flag: enforce unique timestamps (last-write-wins). */
    public static final int SERIES_UNIQUE_TS = Protocol.SERIES_UNIQUE_TS;

    /** The most insert frames {@code insertAsync} leaves unacknowledged (bounded to the 64-seq dedup window). */
    public static final int MAX_IN_FLIGHT = 64;

    private static final int BUF = 1 << 20;               /* send buffer; base receive buffer */
    private static final int IN_KEEP = 16 << 20;          /* retain grown receive buffers up to 16 MiB */
    private static final int INSERT_FRAME_ROWS = 8 << 20; /* as the C client: under 256 MiB for any value type */
    private static final int MAX_STRING = 0xffff;         /* u16 length prefix */
    private static final int MAX_BOUNDS = (Protocol.MAX_FRAME - 64) / Long.BYTES; /* QUERY_BOUNDS, as the C client */
    /* QUERY_TWA carries 60 bytes (Protocol.TWA_HEADER) before its bounds, as the C client */
    private static final int MAX_TWA_BOUNDS = (Protocol.MAX_FRAME - 64 - Protocol.TWA_HEADER) / Long.BYTES;
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);
    /** TCP keepalive of a new connection: first probe after 30 s of silence, then every 10 s, 3 probes. */
    private static final Duration KEEPALIVE_IDLE = Duration.ofSeconds(30);
    private static final Duration KEEPALIVE_INTERVAL = Duration.ofSeconds(10);
    private static final int KEEPALIVE_COUNT = 3;

    private SocketChannel ch;                    /* replaced when a MOVED sends the client to another node */
    private TlsChannel tls;                      /* non-null when TLS is enabled */
    private String targetHost;
    private int targetPort;
    /* waits for the socket with a timeout (or TLS); plain sockets with timeoutNanos == 0 run blocking directly */
    private java.nio.channels.Selector selector;
    private SelectionKey key;
    private boolean blocking;
    private int keyOps;
    private static final java.util.function.Consumer<SelectionKey> NOOP_KEY = k -> {};
    private final TlsChannel.Waiter tlsWaiter = this::awaitSocket;
    private long timeoutNanos;                   /* of each wait for the server; 0: forever */
    private final ByteBuffer out = direct(BUF);  /* write mode; empty between requests */
    private final ByteBuffer inBase = direct(BUF); /* persistent base receive buffer */
    private ByteBuffer in = inBase.flip();       /* read mode: [position, limit) is received, unread data */
    private int bodyLen, bodyEnd;                /* of the reply frame being read */
    private int nextId;                          /* id of the next request */
    private int ackId;                           /* id of the oldest request whose (last) reply is unread */
    private int pending;                         /* insert acknowledgements not yet read */
    private int pendingStatus;                   /* the first error among them */
    private boolean broken, closed;
    private static final long[] EMPTY_LONGS = new long[0];
    private static final float[] EMPTY_FLOATS = new float[0];
    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final Points EMPTY_POINTS = new Points(EMPTY_LONGS, EMPTY_FLOATS);
    private static final int SMALL_BULK = 128;
    private long[] chunkTs = EMPTY_LONGS;        /* reused for RawConsumer */
    private float[] chunkValues = EMPTY_FLOATS;
    private Column chunkColumn;                  /* reused for ValuesConsumer */
    private final Column floatColReuse = Column.ofFloats(EMPTY_FLOATS); /* reused wrapper for packed float32 inserts */
    private final BitSet chunkNulls = new BitSet();
    private int zlevel = -1;                     /* zstd level of packed inserts; 0: plain arrays */
    private int serverVersion;                   /* from HELLO at connect */
    private final java.util.HashMap<String, Long> latestNames = new java.util.HashMap<>(); /* name -> id, latestByName */
    private boolean loginRequired, scram, scramPlus; /* from HELLO: login required, SCRAM-SHA-256 / PLUS */
    private Compressor zstd;                     /* created at the first packed insert */
    private boolean noZstd;                      /* zstd-jni could not be loaded: send plain arrays */
    private byte[] raw = EMPTY_BYTES;            /* the reshaped body of a packed frame */
    private final Pack.Scratch packScratch = new Pack.Scratch();
    private static final byte[] ZEROS = new byte[8];
    private long bytesSent;

    /* protocol 13/16: retry after UNAVAILABLE and MOVED. Bounded to MAX_IN_FLIGHT (64) so a retry never resends
     * outside the server's 64-sequence per-session dedup window. */
    private static final int KEEP_FRAMES = MAX_IN_FLIGHT;
    private static final int KEEP_BYTES = 128 << 20;
    private static final int KEPT_POOL_MAX = 16;
    private static final int KEPT_POOL_MAX_BYTES = 16 << 20;
    private static final Duration DEFAULT_RETRY = Duration.ofSeconds(30);
    private final ArrayDeque<Kept> kept = new ArrayDeque<>();
    private final ArrayDeque<Kept> keptPool = new ArrayDeque<>();
    private long keptBytes;
    private long keptPoolBytes;
    private Kept cur;                            /* the frame being sent into kept; null: not kept or in outKept */
    private int outKeptId;                       /* id of single-flight frame retained in-place in `out` */
    private byte outKeptOp;
    private int outKeptLen;                      /* > 0 iff out[0..outKeptLen) holds frame outKeptId untouched */
    private byte lastOp;
    private long retryNanos = DEFAULT_RETRY.toNanos(); /* the time budget of one request's retries; 0: no retries */
    private ErrorInfo err = ErrorInfo.bare(0);   /* the body of the latest UNAVAILABLE, MOVED, PARTIAL or DROPPED */
    private boolean refused;                     /* an acknowledgement was UNAVAILABLE or MOVED: drain() resends */
    private int refusedId;
    private ErrorInfo refusedErr;
    private ErrorInfo pendingInfo;               /* the body of pendingStatus */
    private boolean delivered;                   /* a frame of the reply to request deliveredId has been handed on */
    private int deliveredId;
    private ConnectOptions opts = ConnectOptions.defaults();
    private List<String> nodes = List.of();
    private int nodeAt;
    private int unackedLost; /* pipelined inserts lost when auto-reconnect replaced a broken socket */
    private final byte[] session; /* protocol 16: non-zero 16-byte client session id across reconnects */
    private long nextSeq = 1; /* protocol 16: monotonic write sequence number (>= 1) */
    private static final java.security.SecureRandom SESSION_RNG = new java.security.SecureRandom();

    private static byte[] generateSession() {
        byte[] s = new byte[16];
        SESSION_RNG.nextBytes(s);
        boolean nonzero = false;
        for (byte b : s) {
            if (b != 0) {
                nonzero = true;
                break;
            }
        }
        if (!nonzero)
            s[0] = 1;
        return s;
    }

    private long takeSeq() {
        long s = nextSeq++;
        if (nextSeq == 0)
            nextSeq = 1;
        return s;
    }

    /** Lightweight unmodifiable random-access list over a fixed array (1 wrapper instead of 2). */
    private static final class ArrayListView<E> extends java.util.AbstractList<E> implements java.util.RandomAccess {
        private final E[] a;

        ArrayListView(E[] a) {
            this.a = a;
        }

        @Override
        public E get(int i) {
            return a[i];
        }

        @Override
        public int size() {
            return a.length;
        }
    }

    /** A request frame kept for a resend. */
    private static final class Kept {
        int id;
        byte op;
        byte[] buf;
        int len;

        Kept(int id, byte op, byte[] buf) {
            this.id = id;
            this.op = op;
            this.buf = buf;
        }

        void reset(int id, byte op, int minCap) {
            this.id = id;
            this.op = op;
            this.len = 0;
            if (buf.length < minCap)
                buf = new byte[allocKeptCap(minCap)];
        }

        void append(ByteBuffer flipped) {
            int n = flipped.remaining();
            if (len + n > buf.length)
                buf = Arrays.copyOf(buf, (int) Math.min(Integer.MAX_VALUE - 8, Math.max((long) len + n, buf.length * 2L)));
            flipped.get(flipped.position(), buf, len, n);
            len += n;
        }
    }

    private static int allocKeptCap(int frameSize) {
        if (frameSize <= (1 << 20)) {
            int cap = Math.max(256, Integer.highestOneBit(frameSize - 1) << 1);
            return cap < frameSize ? frameSize : cap;
        }
        return frameSize;
    }

    private TsdbClient(SocketChannel ch, Duration requestTimeout, TlsChannel tls) throws IOException {
        this(ch, requestTimeout, tls, null);
    }

    private TsdbClient(SocketChannel ch, Duration requestTimeout, TlsChannel tls, byte[] reuseSession)
            throws IOException {
        this.session = reuseSession != null ? reuseSession : generateSession();
        this.ch = ch;
        this.tls = tls;
        this.timeoutNanos = nanos(requestTimeout);
        if (this.timeoutNanos == 0 && tls == null) {
            this.blocking = true;
        } else {
            this.selector = java.nio.channels.Selector.open();
            try {
                ch.configureBlocking(false);
                this.key = ch.register(selector, 0);
            } catch (IOException | RuntimeException e) {
                closeQuietly(ch);
                closeQuietly(selector);
                throw e;
            }
        }
    }

    /** A connect timeout in whole milliseconds, at least 1 when positive (0 would mean "the operating system's"). */
    private static int millis(Duration d) {
        Objects.requireNonNull(d, "connectTimeout");
        if (d.isNegative())
            throw new IllegalArgumentException("negative timeout " + d);
        if (d.isZero())
            return 0;
        try {
            return (int) Math.max(1, Math.min(Integer.MAX_VALUE, (d.toNanos() + 999_999) / 1_000_000));
        } catch (ArithmeticException e) {
            return Integer.MAX_VALUE;
        }
    }

    private static long nanos(Duration d) {
        Objects.requireNonNull(d, "timeout");
        if (d.isNegative())
            throw new IllegalArgumentException("negative timeout " + d);
        try {
            return d.toNanos();
        } catch (ArithmeticException e) {
            return Long.MAX_VALUE / 2; /* centuries: effectively forever, without overflowing the deadline */
        }
    }

    /**
     * Connects to a server, trying every address of {@code host}, with a 10 second timeout per address.
     *
     * @param host a host name or address, such as "127.0.0.1"
     * @param port the server's port, usually {@link #DEFAULT_PORT}
     * @return the connected client
     * @throws TsdbException with {@link Status#ERR_IO} if no address accepts the connection
     */
    public static TsdbClient connect(String host, int port) throws TsdbException {
        return connect(host, port, CONNECT_TIMEOUT);
    }

    /**
     * Connects to a server, trying every address of {@code host}. Requests wait for the server as long as it takes;
     * see {@link #connect(String, int, Duration, Duration)} to bound them.
     *
     * @param host a host name or address
     * @param port the server's port
     * @param timeout how long to wait for each address; zero waits as long as the operating system does
     * @return the connected client
     * @throws TsdbException with {@link Status#ERR_IO} if no address accepts the connection
     */
    public static TsdbClient connect(String host, int port, Duration timeout) throws TsdbException {
        return connect(host, port, timeout, Duration.ZERO);
    }

    /**
     * Connects to a server, trying every address of {@code host}, and bounds every later wait for the server.
     *
     * <p>A server that stalls (a hung disk, a dead peer that never sent a reset) would otherwise block the caller
     * for good. With a request timeout, any wait of {@code requestTimeout} on the socket, sending or receiving,
     * fails the call with a {@link TsdbException} of {@link Status#ERR_IO} ({@link TsdbException#isTimeout()} is
     * {@code true}) and closes the connection: the reply may still arrive, so the stream cannot be trusted any more.
     * Later calls fail with {@link Status#ERR_IO} at once; connect again. The bound applies to each wait, not to a
     * whole call: a large reply that keeps arriving is not cut off.
     *
     * <p>TCP keepalive is on for the connection (first probe after 30 s of silence, then every 10 s, dropped after
     * 3 unanswered probes, where the platform allows); see {@link #setKeepAlive(Duration, Duration, int)}.
     *
     * @param host a host name or address
     * @param port the server's port
     * @param connectTimeout how long to wait for each address, rounded up to whole milliseconds; zero waits as long as
     *        the operating system does
     * @param requestTimeout how long any one wait for the server may take; zero, the default of the other
     *        {@code connect} methods, waits forever
     * @return the connected client
     * @throws TsdbException with {@link Status#ERR_IO} if no address accepts the connection
     * @throws IllegalArgumentException if a timeout is negative
     */
    public static TsdbClient connect(String host, int port, Duration connectTimeout, Duration requestTimeout)
            throws TsdbException {
        nanos(requestTimeout);
        millis(connectTimeout);
        return connect(host, port, ConnectOptions.defaults().connectTimeout(connectTimeout)
                .requestTimeout(requestTimeout));
    }

    /**
     * Connects to a server and logs in, as {@link #connect(String, int, Duration, Duration)} with the options'
     * timeouts; the connect timeout also bounds the HELLO and the login.
     *
     * <p>A server that requires a login ({@code tsdbd} without {@code --no-auth}) gets one with the options' user and
     * password: SCRAM-SHA-256, in which the password never travels and the server proves that it holds the user's
     * verifier before this returns. The keys PBKDF2 derives from the password are cached in the process, so only the
     * first login of a user pays for it. A server that does not ask for a login is used without one, unless the
     * options {@link ConnectOptions#requireAuth require} it.
     *
     * @param host a host name or address
     * @param port the server's port
     * @param options the user, password and timeouts
     * @return the connected client, logged in where the server asks for it
     * @throws TsdbException with {@link Status#ERR_AUTH} if the login fails (an unknown user and a wrong password
     *     alike), the server requires one and the options have no user, or the options require one and the server
     *     does not ask; with {@link Status#ERR_INVALID} for a server older than protocol 16, or a password file that
     *     cannot be read or has no password in its first line (a setup mistake, not a network error to retry); with
     *     {@link Status#ERR_IO} if no address accepts the connection
     * @throws IllegalArgumentException for a user without a password or a user name SCRAM cannot carry (empty, over
     *     255 bytes, or with {@code ,}, {@code =} or NUL)
     */
    public static TsdbClient connect(String host, int port, ConnectOptions options) throws TsdbException {
        Objects.requireNonNull(host, "host");
        Objects.requireNonNull(options, "options");
        options.validate();
        int ms = millis(options.connectTimeout());
        Duration handshake = options.connectTimeout().isZero() ? options.requestTimeout() : options.connectTimeout();
        byte[] pw = options.user() != null ? options.passwordBytes() : null; /* read at every connect */
        try {
            return connectEach(host, port, ms, handshake, options, pw);
        } finally {
            if (pw != null)
                Arrays.fill(pw, (byte) 0);
        }
    }

    private static TsdbClient connectEach(String host, int port, int ms, Duration handshake, ConnectOptions options,
            byte[] pw) throws TsdbException {
        return connectEach(host, port, ms, handshake, options, pw, null);
    }

    private static TsdbClient connectEach(String host, int port, int ms, Duration handshake, ConnectOptions options,
            byte[] pw, byte[] reuseSession) throws TsdbException {
        InetAddress[] addrs;
        try {
            addrs = InetAddress.getAllByName(host);
        } catch (UnknownHostException e) {
            throw new TsdbException(Status.ERR_IO, "unknown host " + host, e);
        }
        IOException last = null;
        for (InetAddress a : addrs) {
            SocketChannel ch = null;
            try {
                ch = SocketChannel.open();
                ch.setOption(StandardSocketOptions.TCP_NODELAY, true);
                ch.socket().connect(new InetSocketAddress(a, port), ms);
                /* before the client exists: its selector is opened last, and only a built client owns it */
                setKeepAlive(ch, KEEPALIVE_IDLE, KEEPALIVE_INTERVAL, KEEPALIVE_COUNT);
                TlsChannel tlsCh = options.tlsOptions() != null ? new TlsChannel(options.tlsOptions(), host, port) : null;
                TsdbClient c = new TsdbClient(ch, handshake, tlsCh, reuseSession);
                try {
                    if (tlsCh != null) {
                        try {
                            tlsCh.handshake(ch, c.tlsWaiter);
                        } catch (IOException e) {
                            throw new TsdbException(Status.ERR_IO, "TLS handshake failed: " + e.getMessage(), e);
                        }
                    }
                    c.hello(); /* before any request: a server older than protocol 16 reads the new frames wrongly */
                    c.login(options, pw);
                    c.setRequestTimeout(options.requestTimeout());
                    c.opts = options;
                    c.targetHost = host;
                    c.targetPort = port;
                } catch (TsdbException | RuntimeException e) {
                    closeQuietly(c.ch);
                    closeQuietly(c.selector);
                    throw e;
                }
                return c;
            } catch (TsdbException e) {
                closeQuietly(ch);
                /* a server of another protocol, or a refused login: no other address helps */
                if (e.status() == Status.ERR_INVALID || e.status() == Status.ERR_AUTH)
                    throw e;
                last = e;
            } catch (IOException | RuntimeException e) {
                closeQuietly(ch);
                if (e instanceof RuntimeException re)
                    throw re;
                last = (IOException) e;
            }
        }
        throw new TsdbException(Status.ERR_IO, "cannot connect to " + host + ":" + port, last);
    }

    /**
     * Changes how long any one wait for the server may take; see {@link #connect(String, int, Duration, Duration)}.
     * Takes effect for the next wait. Like the rest of the client it is not thread safe.
     *
     * @param timeout the bound; zero waits forever
     * @throws IllegalArgumentException if {@code timeout} is negative
     */
    public void setRequestTimeout(Duration timeout) {
        long n = nanos(timeout);
        timeoutNanos = n;
        if (!closed && !broken && tls == null && ch != null)
            configureIoMode(n == 0);
    }

    private void configureIoMode(boolean wantBlocking) {
        if (wantBlocking == blocking)
            return;
        if (wantBlocking) {
            if (key != null) {
                key.cancel();
                key = null;
            }
            keyOps = 0;
            closeQuietly(selector);
            selector = null;
            try {
                ch.configureBlocking(true);
                blocking = true;
            } catch (IOException ignored) {
                broken = true;
                closeQuietly(ch);
            }
        } else {
            java.nio.channels.Selector sel = null;
            try {
                ch.configureBlocking(false);
                sel = java.nio.channels.Selector.open();
                key = ch.register(sel, 0);
                selector = sel;
                keyOps = 0;
                blocking = false;
            } catch (IOException ignored) {
                /* Never silently stay in blocking mode when a request timeout was requested: fail closed. */
                closeQuietly(sel);
                broken = true;
                closeQuietly(ch);
            }
        }
    }

    /**
     * The bound on each wait for the server.
     *
     * @return the request timeout; zero waits forever (the default)
     */
    public Duration requestTimeout() {
        return Duration.ofNanos(timeoutNanos);
    }

    /**
     * Sets the TCP keepalive probes of the connection, which notice a peer that vanished without a reset (power
     * loss, a cut cable, a NAT that forgot the connection) while the connection is idle. They do not bound a
     * request: {@link #setRequestTimeout} does. New connections use 30 s, 10 s and 3 probes.
     *
     * <p>Whether the idle time, interval and count can be set depends on the platform (Linux, macOS and recent
     * Windows can); where one cannot, the system default stays.
     *
     * @param idle silence before the first probe, rounded up to whole seconds
     * @param interval time between probes, rounded up to whole seconds
     * @param count unanswered probes before the connection is dropped
     * @throws IOException if the socket refuses keepalive altogether
     */
    public void setKeepAlive(Duration idle, Duration interval, int count) throws IOException {
        setKeepAlive(ch, idle, interval, count);
    }

    private static void setKeepAlive(SocketChannel ch, Duration idle, Duration interval, int count)
            throws IOException {
        ch.setOption(StandardSocketOptions.SO_KEEPALIVE, true);
        try {
            setExtended(ch, ExtendedSocketOptions.TCP_KEEPIDLE, seconds(idle));
            setExtended(ch, ExtendedSocketOptions.TCP_KEEPINTERVAL, seconds(interval));
            setExtended(ch, ExtendedSocketOptions.TCP_KEEPCOUNT, Math.max(1, count));
        } catch (LinkageError e) {
            /* a runtime image without the jdk.net module: the system defaults stay */
        }
    }

    /**
     * Turns TCP keepalive off, or back on with the settings of a new connection.
     *
     * @param on whether the connection sends keepalive probes
     * @throws IOException if the socket refuses the option
     */
    public void setKeepAlive(boolean on) throws IOException {
        if (on)
            setKeepAlive(KEEPALIVE_IDLE, KEEPALIVE_INTERVAL, KEEPALIVE_COUNT);
        else
            ch.setOption(StandardSocketOptions.SO_KEEPALIVE, false);
    }

    /** A socket option of the connection, or {@code null} where the platform has none (for the tests). */
    <T> T socketOption(java.net.SocketOption<T> opt) throws IOException {
        return ch.supportedOptions().contains(opt) ? ch.getOption(opt) : null;
    }

    private static int seconds(Duration d) {
        long s = d.getSeconds() + (d.getNano() > 0 ? 1 : 0);
        return (int) Math.max(1, Math.min(Integer.MAX_VALUE, s));
    }

    /** A refinement of keepalive: a platform without the option keeps its default rather than failing the connect. */
    private static void setExtended(SocketChannel ch, java.net.SocketOption<Integer> opt, int value) {
        try {
            if (ch.supportedOptions().contains(opt))
                ch.setOption(opt, value);
        } catch (IOException | UnsupportedOperationException | IllegalArgumentException e) {
            /* keeps the system default */
        }
    }

    /**
     * Closes the connection. Pipelined inserts are acknowledged first: the server drops the requests of a closed
     * connection that it has not run yet, so closing without waiting could lose them.
     *
     * @throws TsdbException the first error among the pipelined inserts; the connection is closed regardless
     */
    @Override
    public void close() throws TsdbException {
        if (closed)
            return;
        TsdbException err = null;
        if (!broken && pending > 0) {
            try {
                await();
            } catch (TsdbException e) {
                err = e;
            }
        }
        closed = true;
        kept.clear();
        keptBytes = 0;
        keptPool.clear();
        keptPoolBytes = 0;
        cur = null;
        outKeptLen = 0;
        inBase.clear().flip();
        in = inBase;
        closeQuietly(ch);
        closeQuietly(selector);
        selector = null;
        key = null;
        if (zstd != null)
            zstd.close();
        if (err != null)
            throw err;
    }

    /**
     * Connects to the first of the nodes {@code "host:port,host:port,..."} that answers (IPv6 as {@code [::1]:7070},
     * a node without a port is on 7070) and logs in there as {@link #connect(String, int, ConnectOptions)} does. The
     * list is shuffled once, so a fleet of clients spreads over the nodes. A MOVED without an address, or one whose
     * address cannot be reached, goes on to the next node of the list.
     *
     * @param nodes the nodes, comma separated
     * @param options the user, password and timeouts
     * @return the connected client
     * @throws TsdbException with {@link Status#ERR_INVALID} for an empty list or a node that makes no sense, with
     *     {@link Status#ERR_AUTH} if the login fails, otherwise the last connect error when no node answers
     */
    public static TsdbClient connectNodes(String nodes, ConnectOptions options) throws TsdbException {
        Objects.requireNonNull(nodes, "nodes");
        Objects.requireNonNull(options, "options");
        List<String> list = new ArrayList<>();
        for (String n : nodes.split(",")) {
            if (n.isBlank())
                continue;
            String a = ErrorInfo.parseNode(n);
            if (a == null)
                throw new TsdbException(Status.ERR_INVALID, "\"" + n.trim() + "\" is not a host:port", null);
            list.add(a);
        }
        if (list.isEmpty())
            throw new TsdbException(Status.ERR_INVALID, "no nodes", null);
        Collections.shuffle(list);
        TsdbException last = null;
        for (int i = 0; i < list.size(); i++) {
            String a = list.get(i);
            int colon = a.lastIndexOf(':');
            String host = a.substring(0, colon);
            if (host.startsWith("["))
                host = host.substring(1, host.length() - 1);
            try {
                TsdbClient c = connect(host, Integer.parseInt(a.substring(colon + 1)), options);
                c.nodes = List.copyOf(list);
                c.nodeAt = i;
                return c;
            } catch (TsdbException e) {
                if (e.status() == Status.ERR_AUTH || e.status() == Status.ERR_INVALID)
                    throw e;
                last = e;
            }
        }
        throw last;
    }

    /**
     * Connects to the nodes of a connect string with default options; see
     * {@link #connectNodes(String, ConnectOptions)}.
     *
     * @param nodes the nodes, comma separated
     * @return the connected client
     * @throws TsdbException as {@link #connectNodes(String, ConnectOptions)}
     */
    public static TsdbClient connectNodes(String nodes) throws TsdbException {
        return connectNodes(nodes, ConnectOptions.defaults());
    }

    /**
     * How long one request's retries may take; the default is 30 seconds.
     *
     * @return the time budget, zero if retries are off
     */
    public Duration retry() {
        return Duration.ofNanos(retryNanos);
    }

    /**
     * Sets the time budget of one request's retries. The server answers UNAVAILABLE when a volume's storage is down
     * and MOVED when another node owns it: both mean the request was not applied, so the client waits what the reply
     * asks for ({@code retry_after}), follows a MOVED to the node it names (or the next node of the connect string)
     * and sends the request again, until the budget is spent; then the call fails with {@link UnavailableException}
     * or {@link MovedException}. Zero turns retries off: the first refusal is the answer.
     *
     * @param budget the time budget; zero for none
     * @throws IllegalArgumentException if {@code budget} is negative
     */
    public void setRetry(Duration budget) {
        long n = nanos(budget);
        if (n == 0) {
            kept.clear();
            keptBytes = 0;
            cur = null;
            outKeptLen = 0;
        }
        retryNanos = n;
    }

    /**
     * The body of the latest UNAVAILABLE, MOVED, PARTIAL or DROPPED reply this client read.
     *
     * @return the body; its {@link ErrorInfo#status()} is 0 before any such reply
     */
    public ErrorInfo lastError() {
        return err;
    }

    /**
     * The nodes and volumes the server lists (TOPOLOGY, protocol 13). A single server lists itself.
     *
     * @return the topology
     * @throws TsdbException with {@link Status#ERR_INVALID} from a server older than 13
     */
    public Topology topology() throws TsdbException {
        return readWithReconnect(() -> {
            request();
            begin(Protocol.OP_TOPOLOGY, 0);
            send();
            int st = frame();
            Topology t = null;
            if (st == 0 && (t = Topology.decode(in.slice(in.position(), bodyLen), serverVersion)) == null)
                throw lost(Status.ERR_CORRUPT, "TOPOLOGY reply of " + bodyLen + " bytes");
            endReply();
            check(st);
            return t;
        });
    }

    /**
     * The server's status as {@code key=value} lines (STATUS, a superuser, protocol 13).
     *
     * @return the text
     * @throws TsdbException with {@link Status#ERR_DENIED} for a user who is no superuser
     */
    public String serverStatus() throws TsdbException {
        request();
        begin(Protocol.OP_STATUS, 0);
        send();
        int st = frame();
        String text = null;
        if (st == 0) {
            /* u32 length of the text, then the text: the length must be exactly what follows it */
            if (bodyLen < 4 || Integer.toUnsignedLong(in.getInt(in.position())) != bodyLen - 4L)
                throw lost(Status.ERR_CORRUPT, "STATUS reply of " + bodyLen + " bytes");
            in.getInt();
            byte[] b = new byte[bodyLen - 4];
            in.get(b);
            text = new String(b, StandardCharsets.UTF_8);
        }
        endReply();
        check(st);
        return text;
    }

    /**
     * Whether this connection is encrypted with TLS.
     *
     * @return {@code true} if TLS is active
     */
    public boolean isTls() {
        return tls != null;
    }

    /**
     * Re-establishes the underlying connection (including TLS handshake and SCRAM login) using the configured
     * address(es) and {@link ReconnectOptions} exponential backoff with jitter. Clears any broken state from an
     * earlier I/O error.
     *
     * @throws TsdbException if reconnection fails after all configured attempts, or if authentication fails
     */
    public void reconnect() throws TsdbException {
        reconnectInternal(false);
    }

    private void reconnectInternal(boolean preserveLost) throws TsdbException {
        if (closed)
            throw new IllegalStateException("client is closed");
        List<String> candidates = new ArrayList<>();
        if (targetHost != null && targetPort > 0) {
            candidates.add(targetHost.indexOf(':') >= 0 ? "[" + targetHost + "]:" + targetPort
                    : targetHost + ":" + targetPort);
        }
        for (String n : nodes) {
            if (!candidates.contains(n))
                candidates.add(n);
        }
        if (candidates.isEmpty())
            throw new TsdbException(Status.ERR_INVALID, "no target address available for reconnect", null);
        int lostPending = preserveLost ? unackedLost + pending : 0;
        int carriedStatus = preserveLost ? pendingStatus : 0;
        ErrorInfo carriedInfo = preserveLost ? pendingInfo : null;
        ReconnectOptions ro = opts.reconnectOptions();
        int maxAttempts = ro.maxAttempts();
        TsdbException lastErr = new TsdbException(Status.ERR_IO, "reconnect failed", null);
        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            if (attempt > 0) {
                long delay = ro.delayMillis(attempt - 1);
                if (delay > 0) {
                    try {
                        Thread.sleep(delay);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new TsdbException(Status.ERR_IO, "interrupted during reconnect", ie);
                    }
                }
            }
            for (String addr : candidates) {
                int colon = addr.lastIndexOf(':');
                String h = addr.substring(0, colon);
                if (h.startsWith("[") && h.endsWith("]"))
                    h = h.substring(1, h.length() - 1);
                int p = Integer.parseInt(addr.substring(colon + 1));
                byte[] pw = null;
                try {
                    pw = opts.user() != null ? opts.passwordBytes() : null;
                    int connectMs = millis(opts.connectTimeout());
                    Duration hs = opts.connectTimeout().isZero() ? opts.requestTimeout() : opts.connectTimeout();
                    TsdbClient fresh = connectEach(h, p, connectMs, hs, opts, pw, session);
                    SocketChannel oldCh = ch;
                    java.nio.channels.Selector oldSel = selector;
                    ch = fresh.ch;
                    selector = fresh.selector;
                    key = fresh.key;
                    blocking = fresh.blocking;
                    keyOps = fresh.keyOps;
                    tls = fresh.tls;
                    targetHost = fresh.targetHost;
                    targetPort = fresh.targetPort;
                    fresh.closed = true;
                    broken = false;
                    pending = 0;
                    unackedLost = lostPending;
                    pendingStatus = carriedStatus;
                    pendingInfo = carriedInfo;
                    refused = false;
                    delivered = false;
                    kept.clear();
                    keptBytes = 0;
                    cur = null;
                    outKeptLen = 0;
                    nextId = fresh.nextId;
                    ackId = fresh.ackId;
                    if (in.capacity() > IN_KEEP)
                        in = inBase;
                    in.clear().flip();
                    out.clear();
                    serverVersion = fresh.serverVersion;
                    loginRequired = fresh.loginRequired;
                    scram = fresh.scram;
                    scramPlus = fresh.scramPlus;
                    setRequestTimeout(Duration.ofNanos(timeoutNanos));
                    closeQuietly(oldCh);
                    closeQuietly(oldSel);
                    return;
                } catch (TsdbException e) {
                    if (e.status() == Status.ERR_AUTH || e.status() == Status.ERR_INVALID)
                        throw e;
                    lastErr = e;
                } finally {
                    if (pw != null)
                        Arrays.fill(pw, (byte) 0);
                }
            }
        }
        throw lastErr;
    }

    /**
     * Whether the client can still send requests: not closed, and not broken by a connection failure.
     *
     * @return {@code true} if the connection is usable
     */
    public boolean isOpen() {
        return !closed && !broken;
    }

    /**
     * Exchanges protocol versions with the server.
     *
     * @return the server's protocol version (17 for the server this client is written for)
     * @throws TsdbException with {@link Status#ERR_INVALID} for a server older than protocol 16;
     *     with {@link Status#ERR_IO} on a connection failure
     */
    public int hello() throws TsdbException {
        request();
        begin(Protocol.OP_HELLO, 20);
        out.putInt(Protocol.VERSION).put(session);
        send();
        int st = frame();
        if (st == 0 && bodyLen < 4)
            throw lost(Status.ERR_CORRUPT, "HELLO reply of " + bodyLen + " bytes");
        int v = st == 0 ? in.getInt() : 0;
        if (st == 0 && v >= Protocol.MIN_VERSION) {
            /* version 12: u16 flags, u16 n, n x (u8 len, mechanism); a server that does not say whether it wants a
             * login is not talked to */
            boolean ok = bodyEnd - in.position() >= 4, auth = false, sha = false, plus = false;
            if (ok) {
                auth = (in.getShort() & Protocol.HELLO_AUTH) != 0;
                for (int n = in.getShort() & 0xffff; ok && n > 0; n--) {
                    int len = bodyEnd - in.position() >= 1 ? in.get() & 0xff : -1;
                    ok = len >= 0 && bodyEnd - in.position() >= len;
                    if (ok) {
                        byte[] m = new byte[len];
                        in.get(m);
                        String mech = new String(m, StandardCharsets.ISO_8859_1);
                        sha |= mech.equals(Protocol.SCRAM_SHA256);
                        plus |= mech.equals(Protocol.SCRAM_SHA256_PLUS);
                    }
                }
            }
            if (!ok || in.position() != bodyEnd)
                throw lost(Status.ERR_CORRUPT, "HELLO reply of " + bodyLen + " bytes");
            loginRequired = auth;
            scram = sha;
            scramPlus = plus;
        }
        endReply();
        check(st);
        serverVersion = v;
        if (v < Protocol.MIN_VERSION)
            throw new TsdbException(Status.ERR_INVALID, "tsdbd speaks protocol " + v + "; this client needs "
                    + Protocol.MIN_VERSION + ": upgrade the server", null);
        return v;
    }

    /** After HELLO: logs in when the server asks for it; refuses a server that does not when the options say so. */
    private void login(ConnectOptions o, byte[] pw) throws TsdbException {
        if (!loginRequired) {
            if (o.requireAuth())
                throw Scram.refused("tsdbd does not ask for a login (--no-auth) and the options require one");
            return; /* credentials, if any, are not needed */
        }
        if (o.user() == null)
            throw Scram.refused("tsdbd requires a login: give a user and a password (ConnectOptions)");
        byte[] cb = tls != null ? tls.channelBinding() : null;
        Scram s;
        if (scramPlus && cb != null) {
            s = Scram.plus(o.user(), cb);
        } else if (scram) {
            s = cb != null ? Scram.downgradeCheck(o.user()) : new Scram(o.user());
        } else {
            throw Scram.refused("tsdbd offers no login mechanism this client speaks (SCRAM-SHA-256)");
        }
        byte[] start = s.startBody();
        request();
        begin(Protocol.OP_AUTH_START, start.length);
        out.put(start);
        send();
        Scram.Final f = s.finish(pw, scramMessage());
        request();
        begin(Protocol.OP_AUTH_CONTINUE, f.body().length);
        out.put(f.body());
        send();
        Scram.checkServerFinal(scramMessage(), f.serverSignature());
    }

    /**
     * The reply to AUTH_START or AUTH_CONTINUE: u16 len and exactly that many bytes. The server answers every failure
     * alike (A4), and ERR_INVALID only to a connection that logged in already, which a connect never is.
     */
    private byte[] scramMessage() throws TsdbException {
        int st = frame();
        byte[] m = null;
        if (st == 0) {
            int len = bodyLen >= 2 ? in.getShort() & 0xffff : -1;
            if (len >= 0 && bodyLen == 2 + len) {
                m = new byte[len];
                in.get(m);
            }
        }
        endReply();
        if (st == Status.ERR_AUTH || st == Status.ERR_INVALID)
            throw Scram.refused("tsdbd refused the login (an unknown user or a wrong password)");
        check(st);
        if (m == null)
            throw Scram.refused("the server's SCRAM message is malformed");
        return m;
    }

    /**
     * Sets how inserts travel. With a level other than 0 (the default is -1), inserts of every type, float32
     * included, are packed (delta varints and byte planes) and compressed as one zstd frame each, which takes a few
     * bytes a row on the wire instead of 16 or more. Level 0 sends plain arrays, which costs no CPU; lower negative
     * levels are faster than -1 and compress less, while positive levels compress more.
     *
     * <p>Packing needs zstd-jni at run time; without it the client sends plain arrays.
     *
     * @param level a zstd level from -131072 to 22, or 0 for plain arrays
     * @throws IllegalArgumentException for a level zstd does not have
     */
    public void setCompression(int level) {
        if (level < Compressor.MIN_LEVEL || level > Compressor.MAX_LEVEL)
            throw new IllegalArgumentException("zstd level " + level + " is not in [" + Compressor.MIN_LEVEL + ", "
                    + Compressor.MAX_LEVEL + "]");
        zlevel = level;
    }

    /**
     * The zstd level of inserts.
     *
     * @return the level set by {@link #setCompression(int)}; 0 for plain arrays
     */
    public int compression() {
        return zlevel;
    }

    /**
     * Bytes written to the connection so far: every request frame, headers included.
     *
     * @return the bytes sent since the client connected
     */
    public long bytesSent() {
        return bytesSent;
    }

    // ------------------------------------------------------------------ series

    /**
     * Returns the id of a series, creating it in the server's database directory if it does not exist.
     *
     * @param name the series name, 1 to 65535 bytes of UTF-8
     * @return the series id
     * @throws TsdbException if the server fails, e.g. {@link Status#ERR_READONLY}
     */
    public long series(String name) throws TsdbException {
        return seriesRequest(name, true, null);
    }

    /**
     * Returns the id of a series, optionally creating it.
     *
     * @param name the series name, 1 to 65535 bytes of UTF-8
     * @param create whether to create a missing series
     * @return the series id
     * @throws TsdbException with {@link Status#ERR_NOTFOUND} if the series is missing and {@code create} is false
     */
    public long series(String name, boolean create) throws TsdbException {
        return seriesRequest(name, create, null);
    }

    /**
     * Returns the id of a series, creating it in the volume {@code path} on the server if it does not exist
     * ({@code tsdb_series_at}). Series created with the same path share that volume; the path only matters when the
     * series is created. The volume must be one the operator added ({@code tsdb <dir> volume add}): tsdbd never adds
     * one, and answers {@code ERR_NOTFOUND} for any other path.
     *
     * @param name the series name, 1 to 65535 bytes of UTF-8
     * @param path a directory on the server, or {@code null} or "" for the database directory
     * @return the series id
     * @throws TsdbException if the server cannot create the series or its volume
     */
    public long seriesAt(String name, String path) throws TsdbException {
        return seriesRequest(name, true, path);
    }

    private long seriesRequest(String name, boolean create, String path) throws TsdbException {
        byte[] n = seriesNameBytes(name);
        byte[] p = path != null ? utf8(path, "path") : null;
        request();
        seriesSend(n, create, p);
        return seriesRecv();
    }

    /** The UTF-8 bytes of a series name: not empty, at most 65,535 bytes (IllegalArgumentException otherwise). */
    private static byte[] seriesNameBytes(String name) throws TsdbException {
        byte[] n = utf8(Objects.requireNonNull(name, "name"), "name");
        if (n.length == 0)
            throw new IllegalArgumentException("empty series name");
        return n;
    }

    /** Sends a SERIES request without reading its reply (after request()); replies are read in order by
     * seriesRecv, which latestByName uses to look many names up together. */
    private void seriesSend(byte[] n, boolean create, byte[] p) throws TsdbException {
        begin(Protocol.OP_SERIES, 3 + n.length + (p != null ? 2 + p.length : 0));
        out.put((byte) (create ? 1 : 0)).putShort((short) n.length).put(n);
        if (p != null)
            out.putShort((short) p.length).put(p);
        send();
    }

    /** Reads the reply of the oldest SERIES request not yet read. */
    private long seriesRecv() throws TsdbException {
        int st = frame();
        if (st == 0 && bodyLen != 8)
            throw lost(Status.ERR_CORRUPT, "SERIES reply of " + bodyLen + " bytes");
        long id = st == 0 ? in.getLong() : 0;
        endReply();
        check(st);
        return id;
    }

    /**
     * Returns the name of a series.
     *
     * @param id the series id
     * @return its name
     * @throws TsdbException with {@link Status#ERR_NOTFOUND} for an unknown id
     */
    public String seriesName(long id) throws TsdbException {
        checkId(id);
        request();
        begin(Protocol.OP_SERIES_NAME, 8);
        out.putLong(id);
        send();
        return stringReply("SERIES_NAME");
    }

    // ----------------------------------------------------------------- inserts

    /**
     * Inserts points into one series and waits until they are durable and visible.
     *
     * <p>Rows may come in any order. Writing an existing (series, timestamp) replaces its value; within one batch the
     * later row wins. A batch is applied all or nothing, except that batches over 8M rows are sent as several
     * frames, each applied on its own.
     *
     * @param series the series id
     * @param timestamps ms since the epoch
     * @param values the values; as long as {@code timestamps}
     * @throws TsdbException the first error among this insert and earlier pipelined ones
     */
    public void insert(long series, long[] timestamps, float[] values) throws TsdbException {
        insert(series, timestamps, values, 0, sameLength(timestamps, values));
    }

    /**
     * Inserts {@code length} points from position {@code offset} of the arrays into one series, and waits.
     *
     * @param series the series id
     * @param timestamps ms since the epoch
     * @param values the values
     * @param offset the first row to send
     * @param length the number of rows
     * @throws TsdbException the first error among this insert and earlier pipelined ones
     * @see #insert(long, long[], float[])
     */
    public void insert(long series, long[] timestamps, float[] values, int offset, int length) throws TsdbException {
        insertFrames(series, null, timestamps, values, offset, length);
        await();
    }

    /**
     * Inserts points of several series, one series id per row, and waits until they are durable and visible.
     *
     * @param series the series id of each row
     * @param timestamps ms since the epoch
     * @param values the values
     * @throws TsdbException the first error among this insert and earlier pipelined ones
     * @see #insert(long, long[], float[])
     */
    public void insert(long[] series, long[] timestamps, float[] values) throws TsdbException {
        insert(series, timestamps, values, 0, sameLength(series, timestamps, values));
    }

    /**
     * Inserts {@code length} rows from position {@code offset} of the arrays, one series id per row, and waits.
     *
     * @param series the series id of each row
     * @param timestamps ms since the epoch
     * @param values the values
     * @param offset the first row to send
     * @param length the number of rows
     * @throws TsdbException the first error among this insert and earlier pipelined ones
     */
    public void insert(long[] series, long[] timestamps, float[] values, int offset, int length)
            throws TsdbException {
        insertFrames(0, Objects.requireNonNull(series, "series"), timestamps, values, offset, length);
        await();
    }

    /**
     * Sends an insert into one series without waiting for its acknowledgement. The arrays may be reused as soon as
     * this returns. Errors are reported by {@link #await()}, by the next call that waits, or by {@link #close()}.
     *
     * @param series the series id
     * @param timestamps ms since the epoch
     * @param values the values
     * @throws TsdbException on a connection failure
     */
    public void insertAsync(long series, long[] timestamps, float[] values) throws TsdbException {
        insertAsync(series, timestamps, values, 0, sameLength(timestamps, values));
    }

    /**
     * Sends {@code length} rows from position {@code offset} into one series without waiting.
     *
     * @param series the series id
     * @param timestamps ms since the epoch
     * @param values the values
     * @param offset the first row to send
     * @param length the number of rows
     * @throws TsdbException on a connection failure
     * @see #insertAsync(long, long[], float[])
     */
    public void insertAsync(long series, long[] timestamps, float[] values, int offset, int length)
            throws TsdbException {
        insertFrames(series, null, timestamps, values, offset, length);
    }

    /**
     * Sends an insert of several series, one series id per row, without waiting.
     *
     * @param series the series id of each row
     * @param timestamps ms since the epoch
     * @param values the values
     * @throws TsdbException on a connection failure
     * @see #insertAsync(long, long[], float[])
     */
    public void insertAsync(long[] series, long[] timestamps, float[] values) throws TsdbException {
        insertAsync(series, timestamps, values, 0, sameLength(series, timestamps, values));
    }

    /**
     * Sends {@code length} rows from position {@code offset}, one series id per row, without waiting.
     *
     * @param series the series id of each row
     * @param timestamps ms since the epoch
     * @param values the values
     * @param offset the first row to send
     * @param length the number of rows
     * @throws TsdbException on a connection failure
     * @see #insertAsync(long, long[], float[])
     */
    public void insertAsync(long[] series, long[] timestamps, float[] values, int offset, int length)
            throws TsdbException {
        insertFrames(0, Objects.requireNonNull(series, "series"), timestamps, values, offset, length);
    }

    /**
     * Waits for the acknowledgements of all pipelined inserts.
     *
     * @throws TsdbException the first error among them (the rest were still applied, each on its own)
     */
    public void await() throws TsdbException {
        if (unackedLost > 0) {
            throw new TsdbException(Status.ERR_IO,
                    "connection broke with " + unackedLost + " pipelined insert(s) unacknowledged; outcome unknown",
                    new IOException("unacknowledged pipelined inserts lost on disconnect"));
        }
        if (broken && (pending > 0 || pendingStatus != 0)) {
            int n = Math.max(pending, 1);
            throw new TsdbException(Status.ERR_IO,
                    "connection broke with " + n + " pipelined insert(s) unacknowledged; outcome unknown",
                    new IOException("unacknowledged pipelined inserts lost on disconnect"));
        }
        ready();
        drain();
        int st = pendingStatus;
        ErrorInfo info = pendingInfo;
        pendingStatus = 0;
        pendingInfo = null;
        if (st != 0)
            throw error(st, info);
    }

    /**
     * The number of insert frames sent with {@code insertAsync} whose acknowledgement has not been read.
     *
     * @return outstanding acknowledgements
     */
    public int pending() {
        return pending;
    }

    private void insertFrames(long series, long[] many, long[] ts, float[] values, int off, int n)
            throws TsdbException {
        Objects.requireNonNull(ts, "timestamps");
        Objects.requireNonNull(values, "values");
        Objects.checkFromIndexSize(off, n, ts.length);
        Objects.checkFromIndexSize(off, n, values.length);
        /* Protocol 16: route all float32 inserts through INSERT_VALUES with TSDB_IDEMP so every write
         * carries (session, seq, attempt) and is safe against duplicate-by-default retries. */
        floatColReuse.floats = values;
        floatColReuse.size = values.length;
        try {
            insertValuesFrames(series, many, ts, floatColReuse, off, n);
        } finally {
            floatColReuse.floats = EMPTY_FLOATS;
            floatColReuse.size = 0;
        }
    }

    /**
     * Reads one pipelined acknowledgement. A refused one (UNAVAILABLE, MOVED) that can go again is remembered
     * ({@link #drain} sends it and everything after it again, in order); any other error status is kept for
     * {@link #await()}.
     */
    private void collectOne() throws TsdbException {
        int id = ackId;
        int st = frameRaw(Protocol.MAX_FRAME);
        endReply();
        pending--;
        if (retryable(st) && retryNanos > 0 && hasKept(id)) {
            if (!refused) {
                refused = true;
                refusedId = id;
                refusedErr = err;
            }
        } else if (st != 0 && pendingStatus == 0) {
            pendingStatus = st;
            pendingInfo = isHa(st) ? err : null;
        }
    }

    /**
     * Reads every pending acknowledgement; frames the server refused before doing anything are sent again, in order
     * from the first refused one (also those acknowledged after it: a later frame of the same series must not be
     * overtaken by the earlier one's resend), after what the refusal says, within the time budget.
     */
    private void drain() throws TsdbException {
        if (pending == 0 && !refused) {
            trim();
            return;
        }
        Retry r = null;
        for (;;) {
            while (pending > 0)
                collectOne();
            if (!refused)
                break;
            refused = false;
            ErrorInfo e = refusedErr;
            refusedErr = null;
            if (r == null)
                r = new Retry();
            if (!retryStep(e, r)) {
                if (pendingStatus == 0) {
                    pendingStatus = e.status();
                    pendingInfo = e;
                }
                break;
            }
            ackId = refusedId;
            if (outKeptLen > 0 && outKeptId == refusedId && kept.isEmpty()) {
                resendOutKept();
                pending++;
            } else {
                spillOutKept();
                boolean from = false;
                for (Kept k : kept) {
                    from |= k.id == refusedId;
                    if (from) {
                        resend(k);
                        pending++;
                    }
                }
            }
        }
        trim();
    }

    /** Before a frame is added to a window of pipelined inserts: collects while the window is full, and drains
     * immediately on any refusal so retries never fall outside the 64-sequence dedup window. */
    private void room() throws TsdbException {
        if (refused)
            drain();
        while (pending >= MAX_IN_FLIGHT) {
            collectOne();
            if (refused)
                drain();
        }
        if (retryNanos > 0 && pending > 0 && (kept.size() >= KEEP_FRAMES || keptBytes >= KEEP_BYTES))
            drain();
    }

    // ----------------------------------------------------------------- queries

    /**
     * Returns the points of a series in {@code [start, end)}, oldest first.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @return the points
     * @throws TsdbException if the query fails, or {@link Status#ERR_NOMEM} if the result does not fit in one array
     */
    public Points queryPoints(long series, long start, long end) throws TsdbException {
        return queryPoints(series, start, end, Order.ASC, 0);
    }

    /**
     * Returns the points of a series in {@code [start, end)}, in the given order, at most {@code limit} of them.
     * With {@link Order#DESC} and a limit, this is "the newest N points".
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param order oldest or newest first
     * @param limit the most points to return; 0 for all
     * @return the points
     * @throws TsdbException if the query fails, or {@link Status#ERR_NOMEM} if the result does not fit in one array
     */
    public Points queryPoints(long series, long start, long end, Order order, long limit) throws TsdbException {
        if (!opts.reconnectOptions().isEnabled())
            return queryPointsDirect(series, start, end, order, limit, null);
        return readWithReconnect(() -> queryPointsDirect(series, start, end, order, limit, null));
    }

    /**
     * Returns the points of a series in {@code [start, end)} using the given {@link QueryOptions}: with
     * {@link QueryOptions#filter} only those whose value matches (the limit counts matching points).
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param queryOpts order, limit and filter
     * @return the points
     * @throws TsdbException as {@link #queryPoints(long, long, long, Order, long)}, or {@link Status#ERR_INVALID} for
     *     a filter the series' type does not allow or a server older than protocol version 18
     */
    public Points queryPoints(long series, long start, long end, QueryOptions queryOpts) throws TsdbException {
        Objects.requireNonNull(queryOpts, "queryOpts");
        return readWithReconnect(() -> queryPointsDirect(series, start, end, queryOpts.order(), queryOpts.limit(),
                queryOpts.filter()));
    }

    /**
     * Sends QUERY_RAW, QUERY_VALUES or, with its {@code threshold}, QUERY_LTTB: the order and limit only where they
     * are not the defaults, or where a filter record follows them.
     */
    private void rowsSend(byte op, long series, long start, long end, long threshold, Order order, long limit,
                          ValueFilter filter) throws TsdbException {
        checkId(series);
        if (filter != null)
            requireV18("a value filter");
        boolean hasOpts = order != Order.ASC || limit != 0 || filter != null;
        boolean lttb = op == Protocol.OP_QUERY_LTTB;
        begin(op, (hasOpts ? 33 : 24) + (lttb ? 8 : 0) + (filter != null ? Protocol.FILTER_REC : 0));
        out.putLong(series).putLong(start).putLong(end);
        if (lttb)
            out.putLong(threshold);
        if (hasOpts)
            out.put((byte) (order == Order.DESC ? 1 : 0)).putLong(limit);
        putFilter(out, filter);
        send();
    }

    /** The filter record, nothing for null. */
    private static void putFilter(ByteBuffer b, ValueFilter f) {
        if (f == null)
            return;
        if (f.exact())
            b.put((byte) 2).putLong(f.imin()).putLong(f.imax());
        else
            b.put((byte) 1).putDouble(f.min()).putDouble(f.max());
    }

    private Points queryPointsDirect(long series, long start, long end, Order order, long limit, ValueFilter filter)
            throws TsdbException {
        checkOpts(order, limit);
        checkId(series);
        request();
        rowsSend(Protocol.OP_QUERY_RAW, series, start, end, 0, order, limit, filter);
        int st = frame();
        if (bodyLen == 0 && st != 0) {
            endReply();
            throw error(st);
        }
        int p = in.position();
        int n = bodyLen >= 5 ? in.getInt(p + 1) : -1;
        if (n < 0 || bodyLen != 5 + (long) n * (Long.BYTES + Values.BYTES))
            throw lost(Status.ERR_CORRUPT, "QUERY_RAW chunk of " + bodyLen + " bytes");
        boolean last = in.get(p) != 0;
        in.position(p + 5);
        if (last) {
            Points pts;
            if (n == 0) {
                pts = EMPTY_POINTS;
            } else {
                try {
                    long[] ts = new long[n];
                    float[] vals = new float[n];
                    getLongs(in, ts, 0, n);
                    Values.get(in, vals, 0, n);
                    pts = new Points(ts, vals);
                } catch (Error e) {
                    lost(Status.ERR_IO, "aborted while reading QUERY_RAW reply", e);
                    throw e;
                }
            }
            endReply();
            check(st);
            return pts;
        }
        Collector c = new Collector();
        if (n > 0)
            c.chunk(in, n);
        in.position(bodyEnd);
        for (;;) {
            st = frame();
            if (bodyLen == 0 && st != 0) {
                endReply();
                throw error(st);
            }
            p = in.position();
            n = bodyLen >= 5 ? in.getInt(p + 1) : -1;
            if (n < 0 || bodyLen != 5 + (long) n * (Long.BYTES + Values.BYTES))
                throw lost(Status.ERR_CORRUPT, "QUERY_RAW chunk of " + bodyLen + " bytes");
            last = in.get(p) != 0;
            in.position(p + 5);
            if (n > 0 && !c.overflow)
                c.chunk(in, n);
            if (!last) {
                in.position(bodyEnd);
                continue;
            }
            endReply();
            check(st);
            if (c.overflow)
                throw new TsdbException(Status.ERR_NOMEM, "more points than one array holds; stream them with queryRaw",
                        null);
            return c.result();
        }
    }

    /**
     * Streams the points of a series in {@code [start, end)}, oldest first, chunk by chunk.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param consumer receives the chunks
     * @return {@code true} if every point was delivered, {@code false} if the consumer stopped early
     * @throws TsdbException if the query fails
     */
    public boolean queryRaw(long series, long start, long end, RawConsumer consumer) throws TsdbException {
        return queryRaw(series, start, end, Order.ASC, 0, consumer);
    }

    /**
     * Streams the points of a series in {@code [start, end)}, in the given order, at most {@code limit} of them.
     * The server sends chunks of up to 16384 points, and memory stays bounded however large the result.
     *
     * <p>The protocol cannot cancel a query: when the consumer stops (or throws), the client still reads the rest of
     * the stream, so the connection stays usable. Use a limit to bound the work.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param order oldest or newest first
     * @param limit the most points to return; 0 for all
     * @param consumer receives the chunks
     * @return {@code true} if every point was delivered, {@code false} if the consumer stopped early
     * @throws TsdbException if the query fails
     */
    public boolean queryRaw(long series, long start, long end, Order order, long limit, RawConsumer consumer)
            throws TsdbException {
        return queryRaw(series, start, end, new QueryOptions(order, limit), consumer);
    }

    /**
     * As {@link #queryRaw(long, long, long, Order, long, RawConsumer)} using the given {@link QueryOptions}: with
     * {@link QueryOptions#filter} only the points whose value matches.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param queryOpts order, limit and filter
     * @param consumer receives the chunks
     * @return {@code true} if every point was delivered, {@code false} if the consumer stopped early
     * @throws TsdbException if the query fails
     */
    public boolean queryRaw(long series, long start, long end, QueryOptions queryOpts, RawConsumer consumer)
            throws TsdbException {
        Objects.requireNonNull(consumer, "consumer");
        Objects.requireNonNull(queryOpts, "queryOpts");
        return raw(series, start, end, queryOpts, (b, n) -> {
            if (chunkTs.length < n)
                chunkTs = new long[n];
            if (chunkValues.length < n) /* on its own: queryValues grows chunkTs alone */
                chunkValues = Values.alloc(n);
            getLongs(b, chunkTs, 0, n);
            Values.get(b, chunkValues, 0, n);
            return consumer.accept(chunkTs, chunkValues, n);
        });
    }

    /** Takes one chunk of a raw reply: n timestamps at the buffer's position, then n values. */
    private interface Sink {
        boolean chunk(ByteBuffer b, int n);
    }

    /** Collects a raw reply into growing arrays, decoded straight from the receive buffer. */
    private static final class Collector implements Sink {
        long[] ts = EMPTY_LONGS;
        float[] values = EMPTY_FLOATS;
        int n;
        boolean overflow;

        @Override
        public boolean chunk(ByteBuffer b, int k) {
            if (k > ts.length - n) {
                long cap = Math.max((long) ts.length * 2, (long) n + k);
                if ((long) n + k > Integer.MAX_VALUE - 8) {
                    overflow = true;
                    return false;
                }
                cap = Math.min(cap, Integer.MAX_VALUE - 8);
                ts = Arrays.copyOf(ts, (int) cap);
                values = Arrays.copyOf(values, (int) cap);
            }
            getLongs(b, ts, n, k);
            Values.get(b, values, n, k);
            n += k;
            return true;
        }

        Points result() {
            return n == ts.length ? new Points(ts, values) : new Points(Arrays.copyOf(ts, n), Arrays.copyOf(values, n));
        }
    }

    private boolean raw(long series, long start, long end, QueryOptions q, Sink sink) throws TsdbException {
        checkId(series);
        request();
        rowsSend(Protocol.OP_QUERY_RAW, series, start, end, 0, q.order(), q.limit(), q.filter());
        boolean stopped = false;
        RuntimeException thrown = null;
        for (;;) {
            int st = frame();
            if (bodyLen == 0 && st != 0) { /* refused before streaming: a bare status */
                endReply();
                throw error(st);
            }
            int n = bodyLen >= 5 ? in.getInt(in.position() + 1) : -1;
            if (n < 0 || bodyLen != 5 + (long) n * (Long.BYTES + Values.BYTES))
                throw lost(Status.ERR_CORRUPT, "QUERY_RAW chunk of " + bodyLen + " bytes");
            boolean last = in.get() != 0;
            in.position(in.position() + 4);
            if (n > 0 && !stopped) {
                try {
                    stopped = !sink.chunk(in, n);
                } catch (RuntimeException e) {
                    thrown = e;
                    stopped = true;
                } catch (Error e) {
                    lost(Status.ERR_IO, "consumer failed");
                    throw e;
                }
            }
            if (!last) {
                in.position(bodyEnd);
                continue;
            }
            endReply();
            if (thrown != null)
                throw thrown;
            check(st);
            return !stopped;
        }
    }

    /**
     * Aggregates a series over {@code [start, end)} in fixed intervals aligned to the epoch, like ClickHouse's
     * {@code toStartOfInterval}. Only buckets with rows are returned, oldest first.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param intervalMs the bucket length in ms; 0 for a single bucket starting at {@code start}
     * @return the buckets
     * @throws TsdbException with {@link Status#ERR_INVALID} for a negative interval,
     *     {@link Status#ERR_TOO_MANY_BUCKETS} if the range holds too many, and so on
     */
    public List<Bucket> queryAgg(long series, long start, long end, long intervalMs) throws TsdbException {
        if (!opts.reconnectOptions().isEnabled())
            return buckets(series, start, end, intervalMs, null, QueryOptions.defaults());
        return readWithReconnect(() -> buckets(series, start, end, intervalMs, null, QueryOptions.defaults()));
    }

    /**
     * Aggregates a series over {@code [start, end)} in fixed intervals, in the given order, at most {@code limit}
     * buckets.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param intervalMs the bucket length in ms; 0 for a single bucket starting at {@code start}
     * @param order oldest or newest bucket first
     * @param limit the most buckets to return; 0 for all
     * @return the buckets
     * @throws TsdbException as {@link #queryAgg(long, long, long, long)}
     */
    public List<Bucket> queryAgg(long series, long start, long end, long intervalMs, Order order, long limit)
            throws TsdbException {
        if (!opts.reconnectOptions().isEnabled())
            return buckets(series, start, end, intervalMs, null, new QueryOptions(order, limit));
        return readWithReconnect(() -> buckets(series, start, end, intervalMs, null, new QueryOptions(order, limit)));
    }

    /**
     * Aggregates a series over {@code [start, end)} in fixed intervals using the given {@link QueryOptions}.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param intervalMs the bucket length in ms; 0 for a single bucket starting at {@code start}
     * @param queryOpts order, limit, and approximate summary options
     * @return the buckets
     * @throws TsdbException as {@link #queryAgg(long, long, long, long)}
     */
    public List<Bucket> queryAgg(long series, long start, long end, long intervalMs, QueryOptions queryOpts)
            throws TsdbException {
        Objects.requireNonNull(queryOpts, "queryOpts");
        if (!opts.reconnectOptions().isEnabled())
            return buckets(series, start, end, intervalMs, null, queryOpts);
        return readWithReconnect(() -> buckets(series, start, end, intervalMs, null, queryOpts));
    }

    /**
     * Aggregates a series over {@code [start, end)} in calendar buckets, oldest first.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param group the calendar grouping, or {@code null} for one bucket over the whole range
     * @return the buckets with rows
     * @throws TsdbException with {@link Status#ERR_TOO_MANY_BUCKETS} if the range holds too many buckets, and so on
     * @see #queryGroup(long, long, long, Group, Order, long)
     */
    public List<Bucket> queryGroup(long series, long start, long end, Group group) throws TsdbException {
        return queryGroup(series, start, end, group, Order.ASC, 0);
    }

    /**
     * Aggregates a series over {@code [start, end)} in calendar buckets, in the given order, at most {@code limit}
     * of them. With {@link Order#DESC} and a limit, this is "the last N days" (or months, ...) that have data.
     *
     * <p>The server groups in UTC only. For another time zone the client asks the series' first and last row in the
     * range, computes the UTC instants at which the local periods between them begin ({@link Group#bounds}), and
     * asks for buckets that begin there ({@link #queryBounds}): three requests instead of one.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param group the calendar grouping, or {@code null} for one bucket over the whole range
     * @param order oldest or newest bucket first
     * @param limit the most buckets to return; 0 for all
     * @return the buckets with rows
     * @throws TsdbException with {@link Status#ERR_TOO_MANY_BUCKETS} if the range holds too many buckets, and so on
     * @throws IllegalArgumentException for a negative limit
     */
    public List<Bucket> queryGroup(long series, long start, long end, Group group, Order order, long limit)
            throws TsdbException {
        return queryGroup(series, start, end, group, new QueryOptions(order, limit, false));
    }

    /**
     * Aggregates a series over {@code [start, end)} in calendar buckets using the given {@link QueryOptions}.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param group the calendar grouping, or {@code null} for one bucket over the whole range
     * @param queryOpts order, limit, and approximate summary options
     * @return the buckets with rows
     * @throws TsdbException as {@link #queryGroup(long, long, long, Group, Order, long)}
     */
    public List<Bucket> queryGroup(long series, long start, long end, Group group, QueryOptions queryOpts)
            throws TsdbException {
        Objects.requireNonNull(queryOpts, "queryOpts");
        return readWithReconnect(() -> {
            request();
            if (group == null || group.utc())
                return buckets(series, start, end, 0, group, queryOpts);
            queryFields(queryOpts, 0);
            long[] bounds = localBounds(series, start, end, group, false);
            if (bounds == null)
                return noRows(series, start, end, queryOpts);
            boundsSend(series, start, end, bounds, queryOpts, 0);
            return bucketsReply("QUERY_BOUNDS");
        });
    }

    /**
     * The answer of {@link #localBounds} without rows: none. The server has not seen the filter then: one that the
     * series' type refuses is refused here too, as with rows.
     */
    private <T> List<T> noRows(long series, long start, long end, QueryOptions q) throws TsdbException {
        if (q.filter() != null)
            values(series, start, end, new QueryOptions(Order.ASC, 1).filter(q.filter()), (b, type, n, valid) -> true);
        return Collections.emptyList();
    }

    /**
     * The UTC instants at which the local periods of {@code group} begin, for a query over {@code [start, end)};
     * {@code null} if there is nothing to ask for. The aggregates cut an open range to the first and last row there
     * is; the time-weighted averages ({@code bounded}) cover a bounded side to its end, since a reading before the
     * range carries into it, and cut only an open side.
     */
    private long[] localBounds(long series, long start, long end, Group group, boolean bounded)
            throws TsdbException {
        long[] edge = {start, end == Long.MAX_VALUE ? Long.MIN_VALUE : end - 1};
        boolean[] found = {true, true};
        for (int i = 0; i < 2; i++) {
            if (bounded && (i == 0 ? start != Long.MIN_VALUE : end != Long.MAX_VALUE))
                continue;
            int j = i;
            found[j] = false;
            values(series, start, end, new QueryOptions(i == 0 ? Order.ASC : Order.DESC, 1), (b, type, n, valid) -> {
                if (n > 0) {
                    edge[j] = b.getLong(b.position());
                    found[j] = true;
                }
                return true;
            });
        }
        if (!found[0] || !found[1] || edge[0] > edge[1])
            return null;
        /* the newest row may sit at Long.MAX_VALUE: then the range is beyond what bounds cover anyway */
        long[] bounds = group.bounds(edge[0], edge[1] == Long.MAX_VALUE ? Long.MAX_VALUE : edge[1] + 1);
        /* more local periods than one request carries: the same status as more than the calendar computes */
        if (bounds.length > (bounded ? MAX_TWA_BOUNDS : MAX_BOUNDS))
            throw new TsdbException(Status.ERR_TOO_MANY_BUCKETS, bounds.length + " bounds exceed one request", null);
        return bounds;
    }

    /**
     * Aggregates a series over {@code [start, end)} in buckets that begin at the given UTC instants, oldest first:
     * bucket {@code i} holds the rows in {@code [bounds[i], bounds[i + 1])}, the last one every row from
     * {@code bounds[n - 1]} on. Rows before {@code bounds[0]} belong to no bucket. Only buckets with rows are
     * returned, each with its bound as start.
     *
     * <p>This is how calendar periods in a time zone reach the server: {@link Group#bounds} computes them.
     *
     * <pre>{@code
     * long[] days = Group.of(Unit.DAY).in("America/St_Johns").bounds(start, end);
     * List<Bucket> perDay = client.queryBounds(id, start, end, days);
     * }</pre>
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param bounds the bucket starts in ms since the epoch, strictly increasing; at least one
     * @return the buckets with rows
     * @throws TsdbException with {@link Status#ERR_INVALID} if the bounds do not strictly increase
     * @throws IllegalArgumentException if there are no bounds, or more than one request can carry (about 33 million)
     */
    public List<Bucket> queryBounds(long series, long start, long end, long[] bounds) throws TsdbException {
        return queryBounds(series, start, end, bounds, Order.ASC, 0);
    }

    /**
     * Aggregates a series over {@code [start, end)} in buckets that begin at the given UTC instants, in the given
     * order, at most {@code limit} of them.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param bounds the bucket starts in ms since the epoch, strictly increasing; at least one
     * @param order oldest or newest bucket first
     * @param limit the most buckets to return; 0 for all
     * @return the buckets with rows
     * @throws TsdbException as {@link #queryBounds(long, long, long, long[])}
     * @throws IllegalArgumentException if there are no bounds or too many, or for a negative limit
     */
    public List<Bucket> queryBounds(long series, long start, long end, long[] bounds, Order order, long limit)
            throws TsdbException {
        return queryBounds(series, start, end, bounds, new QueryOptions(order, limit, false));
    }

    /**
     * Aggregates a series over {@code [start, end)} in buckets beginning at the given UTC instants using the given
     * {@link QueryOptions}.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param bounds the bucket starts in ms since the epoch, strictly increasing; at least one
     * @param queryOpts order, limit, and approximate summary options
     * @return the buckets with rows
     * @throws TsdbException as {@link #queryBounds(long, long, long, long[])}
     * @throws IllegalArgumentException if there are no bounds or too many
     */
    public List<Bucket> queryBounds(long series, long start, long end, long[] bounds, QueryOptions queryOpts)
            throws TsdbException {
        Objects.requireNonNull(bounds, "bounds");
        Objects.requireNonNull(queryOpts, "queryOpts");
        if (bounds.length == 0 || bounds.length > MAX_BOUNDS)
            throw new IllegalArgumentException(bounds.length + " bounds: 1 to " + MAX_BOUNDS + " fit in a request");
        return readWithReconnect(() -> {
            request();
            boundsSend(series, start, end, bounds, queryOpts, 0);
            return bucketsReply("QUERY_BOUNDS");
        });
    }

    /** Sends QUERY_BOUNDS, with the {@code fields} byte when it is not 0. */
    private void boundsSend(long series, long start, long end, long[] bounds, QueryOptions q, int base)
            throws TsdbException {
        checkId(series);
        int fields = queryFields(q, base);
        begin(Protocol.OP_QUERY_BOUNDS, 37 + (long) bounds.length * Long.BYTES + fieldsLen(fields));
        out.putLong(series).putLong(start).putLong(end);
        out.put((byte) (q.order() == Order.DESC ? 1 : 0)).putLong(q.limit()).putInt(bounds.length);
        putLongs(bounds, 0, bounds.length);
        if (fields != 0) /* the bounds may have filled the buffer to its last byte */
            space(1).put((byte) fields);
        if (q.filter() != null) /* only then: no flush in the middle of a frame that fits */
            putFilter(space(Protocol.FILTER_REC), q.filter());
        send();
    }

    /**
     * The {@code fields} byte of a bucket query: {@code base} (the spread, or first and last) and what {@code q} asks
     * for. A server that does not know one of them is not asked.
     */
    private int queryFields(QueryOptions q, int base) throws TsdbException {
        if (q.approximate())
            requireV17("an approximate summary query");
        if (q.filter() != null)
            requireV18("a value filter");
        if ((base & Protocol.QFIELDS_FIRST_LAST) != 0)
            requireV18("first and last");
        return base | (q.approximate() ? Protocol.QFIELDS_APPROX : 0)
                | (q.filter() != null ? Protocol.QFIELDS_FILTER : 0);
    }

    private static int fieldsLen(int fields) {
        return (fields != 0 ? 1 : 0) + ((fields & Protocol.QFIELDS_FILTER) != 0 ? Protocol.FILTER_REC : 0);
    }

    /** QUERY_BUCKETS: fixed intervals (group null) or calendar groups, with f64 min/max and exact integers. */
    private List<Bucket> buckets(long series, long start, long end, long interval, Group group, QueryOptions q)
            throws TsdbException {
        request();
        bucketsSend(series, start, end, interval, group, q, 0);
        return bucketsReply("QUERY_BUCKETS");
    }

    /** Sends QUERY_BUCKETS, with the {@code fields} byte when it is not 0. */
    private void bucketsSend(long series, long start, long end, long interval, Group group, QueryOptions q, int base)
            throws TsdbException {
        checkId(series);
        int fields = queryFields(q, base);
        begin(Protocol.OP_QUERY_BUCKETS, 48 + fieldsLen(fields));
        out.putLong(series).putLong(start).putLong(end).putLong(interval);
        out.put((byte) (group != null ? group.unit().code : 0)).putInt(group != null ? group.count() : 0);
        out.put((byte) (q.order() == Order.DESC ? 1 : 0)).putLong(q.limit());
        out.putShort((short) 0); /* no zone: UTC (others come as bounds) */
        if (fields != 0)
            out.put((byte) fields);
        putFilter(out, q.filter());
        send();
    }

    /** The reply of QUERY_BUCKETS or QUERY_BOUNDS: u32 n, n buckets of 64 bytes. */
    private List<Bucket> bucketsReply(String what) throws TsdbException {
        int st = frame();
        if (st != 0) {
            endReply();
            throw error(st);
        }
        int n = bodyLen >= 4 ? in.getInt() : -1;
        if (n < 0 || bodyLen != 4 + (long) n * Protocol.BUCKET_ROW)
            throw lost(Status.ERR_CORRUPT, what + " reply of " + bodyLen + " bytes");
        if (n == 0) {
            endReply();
            return List.of();
        }
        int p = in.position();
        if (n == 1) {
            Bucket one = readBucketAt(p);
            endReply();
            return List.of(one);
        }
        Bucket[] b = new Bucket[n];
        for (int i = 0; i < n; i++, p += Protocol.BUCKET_ROW)
            b[i] = readBucketAt(p);
        endReply();
        return new ArrayListView<>(b);
    }

    private Bucket readBucketAt(int p) {
        return new Bucket(in.getLong(p), in.getLong(p + 8), in.getDouble(p + 16), in.getDouble(p + 24),
                in.getDouble(p + 32), in.getLong(p + 40), in.getLong(p + 48), in.getLong(p + 56));
    }

    private Bucket readBucket() {
        return new Bucket(in.getLong(), in.getLong(), in.getDouble(), in.getDouble(), in.getDouble(), in.getLong(),
                in.getLong(), in.getLong());
    }

    /** The reply of QUERY_BUCKETS or QUERY_BOUNDS with more than a plain bucket per row: u32 n, n rows. */
    private <T> List<T> wideReply(String what, int row, BucketKind<T> k) throws TsdbException {
        int st = frame();
        if (st != 0) {
            endReply();
            throw error(st);
        }
        int n = bodyLen >= 4 ? in.getInt() : -1;
        if (n < 0 || bodyLen != 4 + (long) n * row)
            throw lost(Status.ERR_CORRUPT, what + " reply of " + bodyLen + " bytes");
        @SuppressWarnings("unchecked")
        T[] b = (T[]) new Object[n];
        for (int i = 0; i < n; i++)
            b[i] = k.read();
        endReply();
        return Collections.unmodifiableList(Arrays.asList(b));
    }

    /** Fixed intervals with the spread, or with the first and last value, of each bucket. */
    private <T> List<T> wideEvery(long series, long start, long end, long intervalMs, QueryOptions q, int base, int row,
                                  BucketKind<T> k) throws TsdbException {
        Objects.requireNonNull(q, "queryOpts");
        if (intervalMs < 0) /* as the C and Rust clients: the server's status, without asking it */
            throw new TsdbException(Status.ERR_INVALID, "negative interval", null);
        return readWithReconnect(() -> {
            request();
            bucketsSend(series, start, end, intervalMs, null, q, base);
            return wideReply("QUERY_BUCKETS", row, k);
        });
    }

    private <T> List<T> wideGroup(long series, long start, long end, Group group, QueryOptions q, int base, int row,
                                  BucketKind<T> k) throws TsdbException {
        Objects.requireNonNull(q, "queryOpts");
        return readWithReconnect(() -> {
            request();
            if (group == null || group.utc()) {
                bucketsSend(series, start, end, 0, group, q, base);
                return wideReply("QUERY_BUCKETS", row, k);
            }
            queryFields(q, base); /* before the probes: an older server gets nothing at all */
            long[] bounds = localBounds(series, start, end, group, false);
            if (bounds == null)
                return noRows(series, start, end, q);
            boundsSend(series, start, end, bounds, q, base);
            return wideReply("QUERY_BOUNDS", row, k);
        });
    }

    private <T> List<T> wideBounds(long series, long start, long end, long[] bounds, QueryOptions q, int base, int row,
                                   BucketKind<T> k) throws TsdbException {
        checkBounds(bounds);
        Objects.requireNonNull(q, "queryOpts");
        return readWithReconnect(() -> {
            request();
            boundsSend(series, start, end, bounds, q, base);
            return wideReply("QUERY_BOUNDS", row, k);
        });
    }

    // ------------------------------------------------------------------ spread

    /**
     * Aggregates a series over {@code [start, end)} in fixed intervals, oldest first, with the spread of each bucket:
     * range, population and sample variance and standard deviation.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param intervalMs the bucket length in ms; 0 for a single bucket starting at {@code start}
     * @return the buckets with rows
     * @throws TsdbException with {@link Status#ERR_INVALID} for a negative interval
     */
    public List<SpreadBucket> querySpread(long series, long start, long end, long intervalMs) throws TsdbException {
        return querySpread(series, start, end, intervalMs, Order.ASC, 0);
    }

    /**
     * As {@link #querySpread(long, long, long, long)}, in the given order, at most {@code limit} buckets.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param intervalMs the bucket length in ms; 0 for a single bucket starting at {@code start}
     * @param order oldest or newest bucket first
     * @param limit the most buckets to return; 0 for all
     * @return the buckets with rows
     * @throws TsdbException as {@link #querySpread(long, long, long, long)}
     * @throws IllegalArgumentException for a negative limit
     */
    public List<SpreadBucket> querySpread(long series, long start, long end, long intervalMs, Order order, long limit)
            throws TsdbException {
        return querySpread(series, start, end, intervalMs, new QueryOptions(order, limit, false));
    }

    /**
     * As {@link #querySpread(long, long, long, long)} using the given {@link QueryOptions}.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param intervalMs the bucket length in ms; 0 for a single bucket starting at {@code start}
     * @param queryOpts order, limit, and approximate summary options
     * @return the buckets with rows
     * @throws TsdbException as {@link #querySpread(long, long, long, long)}
     */
    public List<SpreadBucket> querySpread(long series, long start, long end, long intervalMs, QueryOptions queryOpts)
            throws TsdbException {
        return wideEvery(series, start, end, intervalMs, queryOpts, Protocol.SPREAD, Protocol.SPREAD_ROW, spreadKind);
    }

    /**
     * The spread in calendar buckets, as {@link #queryGroup(long, long, long, Group, Order, long)} groups (local
     * periods become bounds here).
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param group the calendar grouping, or {@code null} for one bucket over the whole range
     * @param order oldest or newest bucket first
     * @param limit the most buckets to return; 0 for all
     * @return the buckets with rows
     * @throws TsdbException with {@link Status#ERR_TOO_MANY_BUCKETS} if the range holds too many buckets, and so on
     * @throws IllegalArgumentException for a negative limit
     */
    public List<SpreadBucket> querySpreadGroup(long series, long start, long end, Group group, Order order,
                                               long limit) throws TsdbException {
        return querySpreadGroup(series, start, end, group, new QueryOptions(order, limit, false));
    }

    /**
     * The spread in calendar buckets using the given {@link QueryOptions}.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param group the calendar grouping, or {@code null} for one bucket over the whole range
     * @param queryOpts order, limit, and approximate summary options
     * @return the buckets with rows
     * @throws TsdbException as {@link #querySpreadGroup(long, long, long, Group, Order, long)}
     */
    public List<SpreadBucket> querySpreadGroup(long series, long start, long end, Group group, QueryOptions queryOpts)
            throws TsdbException {
        return wideGroup(series, start, end, group, queryOpts, Protocol.SPREAD, Protocol.SPREAD_ROW, spreadKind);
    }

    /**
     * The spread in buckets that begin at the given UTC instants, as {@link #queryBounds(long, long, long, long[],
     * Order, long)}.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param bounds the bucket starts in ms since the epoch, strictly increasing; at least one
     * @param order oldest or newest bucket first
     * @param limit the most buckets to return; 0 for all
     * @return the buckets with rows
     * @throws TsdbException with {@link Status#ERR_INVALID} if the bounds do not increase
     * @throws IllegalArgumentException if there are no bounds or too many, or for a negative limit
     */
    public List<SpreadBucket> querySpreadBounds(long series, long start, long end, long[] bounds, Order order,
                                                long limit) throws TsdbException {
        return querySpreadBounds(series, start, end, bounds, new QueryOptions(order, limit, false));
    }

    /**
     * The spread in buckets beginning at the given UTC instants using the given {@link QueryOptions}.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param bounds the bucket starts in ms since the epoch, strictly increasing; at least one
     * @param queryOpts order, limit, and approximate summary options
     * @return the buckets with rows
     * @throws TsdbException as {@link #querySpreadBounds(long, long, long, long[], Order, long)}
     * @throws IllegalArgumentException if there are no bounds or too many
     */
    public List<SpreadBucket> querySpreadBounds(long series, long start, long end, long[] bounds,
                                                QueryOptions queryOpts) throws TsdbException {
        return wideBounds(series, start, end, bounds, queryOpts, Protocol.SPREAD, Protocol.SPREAD_ROW, spreadKind);
    }

    // --------------------------------------------------------- first and last

    /**
     * Aggregates a series over {@code [start, end)} in fixed intervals with the first and the last value of each
     * bucket: candles (open, high, low, close) and the change of a meter. Protocol version 18.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param intervalMs the bucket length in ms; 0 for a single bucket starting at {@code start}
     * @param queryOpts order, limit, approximate summary options and filter
     * @return the buckets with rows
     * @throws TsdbException with {@link Status#ERR_INVALID} for a negative interval or a server older than version 18
     */
    public List<FirstLastBucket> queryFirstLast(long series, long start, long end, long intervalMs,
                                                QueryOptions queryOpts) throws TsdbException {
        return wideEvery(series, start, end, intervalMs, queryOpts, Protocol.QFIELDS_FIRST_LAST,
                Protocol.FIRST_LAST_ROW, firstLastKind);
    }

    /**
     * The first and last value in calendar buckets, as {@link #queryGroup(long, long, long, Group, QueryOptions)}
     * groups.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param group the calendar grouping, or {@code null} for one bucket over the whole range
     * @param queryOpts order, limit, approximate summary options and filter
     * @return the buckets with rows
     * @throws TsdbException as {@link #queryFirstLast}
     */
    public List<FirstLastBucket> queryFirstLastGroup(long series, long start, long end, Group group,
                                                     QueryOptions queryOpts) throws TsdbException {
        return wideGroup(series, start, end, group, queryOpts, Protocol.QFIELDS_FIRST_LAST, Protocol.FIRST_LAST_ROW,
                firstLastKind);
    }

    /**
     * The first and last value in buckets that begin at the given UTC instants, as
     * {@link #queryBounds(long, long, long, long[], QueryOptions)}.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param bounds the bucket starts in ms since the epoch, strictly increasing; at least one
     * @param queryOpts order, limit, approximate summary options and filter
     * @return the buckets with rows
     * @throws TsdbException as {@link #queryFirstLast}
     * @throws IllegalArgumentException if there are no bounds or too many
     */
    public List<FirstLastBucket> queryFirstLastBounds(long series, long start, long end, long[] bounds,
                                                      QueryOptions queryOpts) throws TsdbException {
        return wideBounds(series, start, end, bounds, queryOpts, Protocol.QFIELDS_FIRST_LAST, Protocol.FIRST_LAST_ROW,
                firstLastKind);
    }

    // -------------------------------------------------------------- resampling

    /**
     * One value for each time {@code start}, {@code start + stepMs}, ... below {@code end}, made from the readings
     * around it: a regular series again from one stored on change, and series of different rates on one time axis.
     * Every time of the grid is returned, with a null where there is no value: before the first reading, after the last
     * one (except {@link ResampleMethod#PREVIOUS} and {@link ResampleMethod#NEAREST}), next to a reading that is null,
     * and where the readings are more than {@link ResampleOptions#maxGapMs} apart. Readings outside the range are used
     * as well. Protocol version 18.
     *
     * @param series the series id
     * @param start the first time of the grid
     * @param end the end of the grid, excluded
     * @param stepMs the distance between two times in ms; 0 for {@code start} alone
     * @param o the method, the longest gap, order and limit
     * @return the times and their values: of the series' type for PREVIOUS and NEAREST, else float64
     * @throws TsdbException with {@link Status#ERR_INVALID} for a negative step, a bool or state series with a method
     *     that computes values, or a server older than version 18; {@link Status#ERR_TOO_MANY_BUCKETS} for more than
     *     4 Mi times
     */
    public ValuePoints queryResample(long series, long start, long end, long stepMs, ResampleOptions o)
            throws TsdbException {
        Objects.requireNonNull(o, "options");
        return readWithReconnect(() -> {
            checkId(series);
            request();
            requireV18("queryResample");
            begin(Protocol.OP_QUERY_RESAMPLE, Protocol.RESAMPLE_LEN);
            putResample(out, series, start, end, stepMs, o);
            send();
            ValueCollector c = new ValueCollector();
            valuesRead("QUERY_RESAMPLE", c);
            if (c.overflow || c.mixed)
                throw new TsdbException(c.mixed ? Status.ERR_CORRUPT : Status.ERR_NOMEM, "QUERY_RESAMPLE reply", null);
            return c.result();
        });
    }

    /** The payload of QUERY_RESAMPLE. */
    private static void putResample(ByteBuffer b, long series, long start, long end, long stepMs, ResampleOptions o) {
        b.putLong(series).putLong(start).putLong(end).putLong(stepMs);
        b.put((byte) o.method().code).put((byte) (o.order() == Order.DESC ? 1 : 0));
        b.put((byte) (o.approximate() ? QueryOptions.QOPT_APPROXIMATE : 0)).put((byte) 0);
        b.putLong(o.maxGapMs()).putLong(o.limit());
    }

    // ------------------------------------------------- time-weighted averages

    /**
     * Time-weighted averages of a series over {@code [start, end)} in fixed intervals: each
     * reading weighted by how long it held, so a reading made once an hour counts as much as an hour of readings
     * made every second. A reading before the range carries into it.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param intervalMs the bucket length in ms; 0 for a single bucket starting at {@code start}
     * @param opts method, gap limit, order and limit
     * @return the buckets with readings or coverage
     * @throws TsdbException with {@link Status#ERR_INVALID} for a negative interval or a state series
     */
    public List<TwaBucket> queryTwa(long series, long start, long end, long intervalMs, TwaOptions opts)
            throws TsdbException {
        Objects.requireNonNull(opts, "opts");
        if (intervalMs < 0)
            throw new TsdbException(Status.ERR_INVALID, "negative interval", null);
        return readWithReconnect(() -> twa(series, start, end, intervalMs, 0, 0, new long[0], opts));
    }

    /**
     * Time-weighted averages in calendar buckets. For a time zone other than UTC the client
     * computes the local periods' bounds: over a bounded range to its ends, over an open side to the first or last
     * row there is.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param group the calendar grouping, or {@code null} for one bucket over the whole range
     * @param opts method, gap limit, order and limit
     * @return the buckets with readings or coverage
     * @throws TsdbException with {@link Status#ERR_INVALID} for a state series
     */
    public List<TwaBucket> queryTwaGroup(long series, long start, long end, Group group, TwaOptions opts)
            throws TsdbException {
        Objects.requireNonNull(opts, "opts");
        return readWithReconnect(() -> {
            if (group == null)
                return twa(series, start, end, 0, 0, 0, new long[0], opts);
            if (group.utc())
                return twa(series, start, end, 0, group.unit().code, group.count(), new long[0], opts);
            request();
            long[] bounds = localBounds(series, start, end, group, true);
            return bounds == null ? Collections.emptyList() : twa(series, start, end, 0, 0, 0, bounds, opts);
        });
    }

    /**
     * Time-weighted averages in buckets that begin at the given UTC instants.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param bounds the bucket starts in ms since the epoch, strictly increasing; at least one
     * @param opts method, gap limit, order and limit
     * @return the buckets with readings or coverage
     * @throws TsdbException with {@link Status#ERR_INVALID} if the bounds do not increase or for a state series
     * @throws IllegalArgumentException if there are no bounds or too many
     */
    public List<TwaBucket> queryTwaBounds(long series, long start, long end, long[] bounds, TwaOptions opts)
            throws TsdbException {
        Objects.requireNonNull(opts, "opts");
        checkBounds(bounds, MAX_TWA_BOUNDS);
        return readWithReconnect(() -> twa(series, start, end, 0, 0, 0, bounds, opts));
    }

    /** QUERY_TWA and its reply: u32 n, n buckets of 40 bytes. */
    private List<TwaBucket> twa(long series, long start, long end, long interval, int unit, int count, long[] bounds,
                                TwaOptions o) throws TsdbException {
        checkId(series);
        if (o.approximate())
            requireV17("queryTwa(approximate)");
        request();
        begin(Protocol.OP_QUERY_TWA, Protocol.TWA_HEADER + (long) bounds.length * Long.BYTES);
        out.putLong(series).putLong(start).putLong(end);
        out.put((byte) (o.method() == TwaMethod.LINEAR ? 1 : 0)).put((byte) (o.order() == Order.DESC ? 1 : 0));
        out.put((byte) unit).put((byte) (o.approximate() ? Protocol.TWA_F_APPROX : 0));
        out.putLong(o.maxGapMs()).putLong(o.limit()).putLong(interval);
        out.putInt(count).putInt(bounds.length);
        putLongs(bounds, 0, bounds.length);
        send();
        int st = frame();
        if (st != 0) {
            endReply();
            throw error(st);
        }
        int n = bodyLen >= 4 ? in.getInt() : -1;
        if (n < 0 || bodyLen != 4 + (long) n * Protocol.TWA_ROW)
            throw lost(Status.ERR_CORRUPT, "QUERY_TWA reply of " + bodyLen + " bytes");
        TwaBucket[] b = new TwaBucket[n];
        for (int i = 0; i < n; i++)
            b[i] = new TwaBucket(in.getLong(), in.getDouble(), in.getDouble(), in.getLong(), in.getLong());
        endReply();
        return Collections.unmodifiableList(Arrays.asList(b));
    }

    private static void checkOpts(Order order, long limit) {
        Objects.requireNonNull(order, "order");
        if (limit < 0)
            throw new IllegalArgumentException("negative limit");
    }

    private static void checkBounds(long[] bounds) {
        checkBounds(bounds, MAX_BOUNDS);
    }

    private static void checkBounds(long[] bounds, int max) {
        Objects.requireNonNull(bounds, "bounds");
        if (bounds.length == 0 || bounds.length > max)
            throw new IllegalArgumentException(bounds.length + " bounds: 1 to " + max + " fit in a request");
    }

    // -------------------------------------------------------------------- LTTB

    /**
     * Downsamples a series for a chart: at most {@code threshold} points of {@code [start,
     * end)} that keep the shape of the line (Largest-Triangle-Three-Buckets), oldest first, with their stored
     * values. The first and last points are always kept; a range of {@code threshold} points or fewer comes back
     * whole.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param threshold the most points to keep, at least 3
     * @return the chosen points
     * @throws TsdbException with {@link Status#ERR_INVALID} for a threshold below 3 or a state series
     */
    public ValuePoints queryLttb(long series, long start, long end, long threshold) throws TsdbException {
        return queryLttb(series, start, end, threshold, Order.ASC, 0);
    }

    /**
     * As {@link #queryLttb(long, long, long, long)}, newest first with {@link Order#DESC} and only the first
     * {@code limit} of the chosen points in that order; the choice does not change.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param threshold the most points to keep, at least 3
     * @param order oldest or newest first
     * @param limit the most points to return; 0 for all
     * @return the chosen points
     * @throws TsdbException as {@link #queryLttb(long, long, long, long)}
     */
    public ValuePoints queryLttb(long series, long start, long end, long threshold, Order order, long limit)
            throws TsdbException {
        return queryLttb(series, start, end, threshold, new QueryOptions(order, limit));
    }

    /**
     * As {@link #queryLttb(long, long, long, long)} using the given {@link QueryOptions}: with
     * {@link QueryOptions#filter} the points are chosen from those whose value matches.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param threshold the most points to keep, at least 3
     * @param queryOpts order, limit and filter
     * @return the chosen points
     * @throws TsdbException as {@link #queryLttb(long, long, long, long)}
     */
    public ValuePoints queryLttb(long series, long start, long end, long threshold, QueryOptions queryOpts)
            throws TsdbException {
        Objects.requireNonNull(queryOpts, "queryOpts");
        return readWithReconnect(() -> {
            request();
            ValueCollector c = new ValueCollector();
            valuesStream(Protocol.OP_QUERY_LTTB, series, start, end, queryOpts, threshold, c);
            if (c.overflow || c.mixed)
                throw new TsdbException(c.mixed ? Status.ERR_CORRUPT : Status.ERR_NOMEM, "QUERY_LTTB reply", null);
            return c.result();
        });
    }

    // ------------------------------------------------------------- value types

    /**
     * Returns the id of a series of {@code type}, creating it in the database directory if it does not exist.
     *
     * @param name the series name, 1 to 65535 bytes of UTF-8
     * @param type the value type
     * @return the series id
     * @throws TsdbException with {@link Status#ERR_INVALID} if the series exists with another type
     */
    public long seriesCreate(String name, ValueType type) throws TsdbException {
        return seriesCreate(name, type, null);
    }

    /**
     * Returns the id of a series of {@code type}, creating it in the volume {@code path} on the server if it does
     * not exist. An existing series keeps its type and volume.
     *
     * @param name the series name, 1 to 65535 bytes of UTF-8
     * @param type the value type
     * @param path a directory on the server, or {@code null} or "" for the database directory
     * @return the series id
     * @throws TsdbException with {@link Status#ERR_INVALID} if the series exists with another type
     */
    public long seriesCreate(String name, ValueType type, String path) throws TsdbException {
        return seriesCreate(name, type, path, false);
    }

    /**
     * Returns the id of a series of {@code type}, creating it in the volume {@code path} on the server if it does
     * not exist.
     *
     * @param name the series name, 1 to 65535 bytes of UTF-8
     * @param type the value type
     * @param path a directory on the server, or {@code null} or "" for the database directory
     * @param uniqueTimestamps if {@code true}, enforce unique timestamps (last-write-wins); default {@code false}
     *     allows duplicate same-millisecond timestamps preserved in insertion order. Rejected for
     *     {@link ValueType#COUNTER}.
     * @return the series id
     * @throws TsdbException with {@link Status#ERR_INVALID} if the series exists with another type or flags
     */
    public long seriesCreate(String name, ValueType type, String path, boolean uniqueTimestamps) throws TsdbException {
        return seriesCreateEx(name, type, path, uniqueTimestamps ? SERIES_UNIQUE_TS : 0);
    }

    /**
     * Returns the id of a series of {@code type} with series {@code flags} (e.g. {@link #SERIES_UNIQUE_TS}),
     * creating it in the volume {@code path} if it does not exist.
     *
     * @param name the series name, 1 to 65535 bytes of UTF-8
     * @param type the value type
     * @param path a directory on the server, or {@code null} or "" for the database directory
     * @param flags immutable series flags bitmask (0 or {@link #SERIES_UNIQUE_TS})
     * @return the series id
     * @throws TsdbException with {@link Status#ERR_INVALID} if the series exists with another type or flags, or
     *     unknown flag bits are set
     */
    public long seriesCreateEx(String name, ValueType type, String path, int flags) throws TsdbException {
        if ((flags & ~0xff) != 0)
            throw new TsdbException(Status.ERR_INVALID, "unknown series flags: " + flags, null);
        byte[] n = utf8(Objects.requireNonNull(name, "name"), "name");
        if (n.length == 0)
            throw new IllegalArgumentException("empty series name");
        Objects.requireNonNull(type, "type");
        byte[] p = path != null ? utf8(path, "path") : new byte[0];
        request();
        begin(Protocol.OP_SERIES_CREATE, 6 + n.length + p.length);
        out.put((byte) type.code).put((byte) flags).putShort((short) n.length).put(n).putShort((short) p.length).put(p);
        send();
        int st = frame();
        if (st == 0 && bodyLen != 8)
            throw lost(Status.ERR_CORRUPT, "SERIES_CREATE reply of " + bodyLen + " bytes");
        long id = st == 0 ? in.getLong() : 0;
        endReply();
        check(st);
        return id;
    }

    /**
     * Returns the immutable series flags bitmask (see {@link #SERIES_UNIQUE_TS}) of a series.
     *
     * @param id the series id
     * @return the flags bitmask
     * @throws TsdbException with {@link Status#ERR_NOTFOUND} for an unknown id
     */
    public int seriesFlags(long id) throws TsdbException {
        checkId(id);
        request();
        begin(Protocol.OP_SERIES_FLAGS, 8);
        out.putLong(id);
        send();
        int st = frame();
        if (st == 0 && bodyLen != 4)
            throw lost(Status.ERR_CORRUPT, "SERIES_FLAGS reply of " + bodyLen + " bytes");
        int flags = st == 0 ? in.getInt() : 0;
        endReply();
        check(st);
        return flags;
    }

    /**
     * Lists series visible to the caller (filtered by read grants) whose names start with {@code prefix},
     * in ascending {@code (volume, local_id)} order.
     *
     * @param prefix name prefix filter (may be {@code null} or empty for all series)
     * @param limit maximum entries to return ({@code 0} uses server default 1000; max 65536)
     * @param cursor inclusive minimum series id ({@code 0} starts at the beginning)
     * @return one page of series and the next cursor ({@code 0} when done)
     * @throws TsdbException on server or I/O error
     */
    public SeriesListPage seriesList(String prefix, int limit, long cursor) throws TsdbException {
        if (limit < 0 || limit > Protocol.SERIES_LIST_MAX)
            throw new IllegalArgumentException("limit out of range: " + limit);
        byte[] pfx = prefix != null ? utf8(prefix, "prefix") : new byte[0];
        request();
        begin(Protocol.OP_SERIES_LIST, 16 + pfx.length);
        out.putInt(limit).putShort((short) pfx.length).putShort((short) 0).putLong(cursor);
        if (pfx.length > 0)
            putBytes(pfx);
        send();
        int st = frame();
        SeriesListPage page = null;
        if (st == 0) {
            if (bodyLen < 12)
                throw lost(Status.ERR_CORRUPT, "SERIES_LIST reply of " + bodyLen + " bytes");
            long nextCursor = in.getLong();
            int count = in.getInt();
            if (count < 0 || count > Protocol.SERIES_LIST_MAX)
                throw lost(Status.ERR_CORRUPT, "SERIES_LIST bad count " + count);
            List<SeriesInfo> list = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                if (bodyEnd - in.position() < 12)
                    throw lost(Status.ERR_CORRUPT, "SERIES_LIST truncated entry");
                long sid = in.getLong();
                ValueType vt = ValueType.of(in.get() & 0xff);
                if (vt == null)
                    throw lost(Status.ERR_CORRUPT, "SERIES_LIST unknown value type");
                int flags = in.get() & 0xff;
                int nlen = in.getShort() & 0xffff;
                if (bodyEnd - in.position() < nlen)
                    throw lost(Status.ERR_CORRUPT, "SERIES_LIST truncated name");
                byte[] nb = new byte[nlen];
                in.get(nb);
                String sname;
                try {
                    sname = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(nb)).toString();
                } catch (CharacterCodingException e) {
                    throw lost(Status.ERR_CORRUPT, "SERIES_LIST invalid UTF-8 name");
                }
                list.add(new SeriesInfo(sid, vt, flags, sname));
            }
            if (in.position() != bodyEnd)
                throw lost(Status.ERR_CORRUPT, "SERIES_LIST trailing bytes");
            page = new SeriesListPage(list, nextCursor);
        }
        endReply();
        check(st);
        return page;
    }

    /**
     * Creates or opens a fast persistent counter series ({@link ValueType#COUNTER}) in the default volume.
     *
     * @param name the series name
     * @return the series id
     * @throws TsdbException if the series exists with another type or on I/O error
     */
    public long counterCreate(String name) throws TsdbException {
        return seriesCreateEx(name, ValueType.COUNTER, null, 0);
    }

    /**
     * Creates or opens a fast persistent counter series ({@link ValueType#COUNTER}) in volume {@code path}.
     *
     * @param name the series name
     * @param path volume directory on the server, or {@code null} for the default volume
     * @return the series id
     * @throws TsdbException if the series exists with another type or on I/O error
     */
    public long counterCreate(String name, String path) throws TsdbException {
        return seriesCreateEx(name, ValueType.COUNTER, path, 0);
    }

    /**
     * Adds {@code delta} to counter {@code series} at timestamp {@code ts} (ms since the epoch) and waits.
     *
     * @param series the counter series id
     * @param ts timestamp in ms since the epoch
     * @param delta signed delta ({@link Long#MIN_VALUE} is rejected)
     * @throws IllegalArgumentException if {@code delta == Long.MIN_VALUE}
     * @throws TsdbException on server or I/O error
     */
    public void counterAdd(long series, long ts, long delta) throws TsdbException {
        if (delta == Long.MIN_VALUE)
            throw new IllegalArgumentException("counter delta cannot be Long.MIN_VALUE (reserved for null)");
        insertSeriesValues(series, new long[] {ts}, Column.ofCounters(delta));
    }

    /**
     * Increments counter {@code series} by {@code +1} at timestamp {@code ts} (ms since the epoch) and waits.
     *
     * @param series the counter series id
     * @param ts timestamp in ms since the epoch
     * @throws TsdbException on server or I/O error
     */
    public void counterIncrement(long series, long ts) throws TsdbException {
        counterAdd(series, ts, 1L);
    }

    /**
     * Adds a batch of {@code deltas} to counter {@code series} at {@code timestamps} and waits.
     *
     * @param series the counter series id
     * @param timestamps timestamps in ms since the epoch
     * @param deltas signed deltas (same length as {@code timestamps}; {@link Long#MIN_VALUE} is rejected)
     * @throws IllegalArgumentException if lengths differ or any delta is {@link Long#MIN_VALUE}
     * @throws TsdbException on server or I/O error
     */
    public void counterAddBatch(long series, long[] timestamps, long[] deltas) throws TsdbException {
        checkCounterDeltas(deltas);
        insertSeriesValues(series, timestamps, Column.ofCounters(deltas));
    }

    /**
     * Sends a batch of counter {@code deltas} without waiting for the reply; call {@link #await()} to collect.
     *
     * @param series the counter series id
     * @param timestamps timestamps in ms since the epoch
     * @param deltas signed deltas (same length as {@code timestamps}; {@link Long#MIN_VALUE} is rejected)
     * @throws IllegalArgumentException if lengths differ or any delta is {@link Long#MIN_VALUE}
     * @throws TsdbException on server or I/O error
     */
    public void counterAddBatchAsync(long series, long[] timestamps, long[] deltas) throws TsdbException {
        checkCounterDeltas(deltas);
        insertSeriesValuesAsync(series, timestamps, Column.ofCounters(deltas));
    }

    /**
     * Returns the clamped {@code long} range total of counter {@code series} in {@code [start, end)}, or {@code 0}
     * if empty.
     *
     * @param series the counter series id
     * @param start inclusive start timestamp in ms (or {@link Long#MIN_VALUE})
     * @param end exclusive end timestamp in ms (or {@link Long#MAX_VALUE})
     * @return the clamped sum over {@code [start, end)}, or {@code 0} if empty
     * @throws TsdbException on server or I/O error
     */
    public long counterTotal(long series, long start, long end) throws TsdbException {
        List<Bucket> buckets = queryAgg(series, start, end, 0);
        return buckets.isEmpty() ? 0L : buckets.get(0).isum();
    }

    private static void checkCounterDeltas(long[] deltas) {
        Objects.requireNonNull(deltas, "deltas");
        for (long d : deltas) {
            if (d == Long.MIN_VALUE)
                throw new IllegalArgumentException("counter delta cannot be Long.MIN_VALUE (reserved for null)");
        }
    }

    /**
     * Returns the value type of a series.
     *
     * @param id the series id
     * @return its type
     * @throws TsdbException with {@link Status#ERR_NOTFOUND} for an unknown id
     */
    public ValueType seriesType(long id) throws TsdbException {
        checkId(id);
        request();
        begin(Protocol.OP_SERIES_TYPE, 8);
        out.putLong(id);
        send();
        int st = frame();
        ValueType t = null;
        if (st == 0 && (bodyLen != 1 || (t = ValueType.of(in.get())) == null))
            throw lost(Status.ERR_CORRUPT, "SERIES_TYPE reply");
        endReply();
        check(st);
        return t;
    }

    /**
     * Returns the code of a state name in the dictionary of a state series' volume, adding the name if it is new.
     * Codes start at 1 and never change.
     *
     * <p>The series only selects the volume whose dictionary is used: tsdbd accepts any series of that volume, of
     * any type.
     *
     * @param series a state series
     * @param name the state name, 1 to 65535 bytes of UTF-8
     * @return its code
     * @throws TsdbException with {@link Status#ERR_NOTFOUND} for an unknown series
     */
    public int state(long series, String name) throws TsdbException {
        return stateRequest(series, name, true);
    }

    /**
     * Returns the code of an existing state name.
     *
     * @param series a state series
     * @param name the state name
     * @return its code
     * @throws TsdbException with {@link Status#ERR_NOTFOUND} if the name has no code
     */
    public int stateLookup(long series, String name) throws TsdbException {
        return stateRequest(series, name, false);
    }

    /**
     * Returns the name of a state code.
     *
     * @param series a state series
     * @param code the code
     * @return its name
     * @throws TsdbException with {@link Status#ERR_NOTFOUND} for an unknown code
     */
    public String stateName(long series, int code) throws TsdbException {
        checkId(series);
        request();
        begin(Protocol.OP_STATE_NAME, 12);
        out.putLong(series).putInt(code);
        send();
        return stringReply("STATE_NAME");
    }

    private int stateRequest(long series, String name, boolean create) throws TsdbException {
        byte[] n = utf8(Objects.requireNonNull(name, "name"), "name");
        if (n.length == 0)
            throw new IllegalArgumentException("empty state name");
        checkId(series);
        request();
        begin(Protocol.OP_STATE, 11 + n.length);
        out.putLong(series).put((byte) (create ? 1 : 0)).putShort((short) n.length).put(n);
        send();
        return u32Reply("STATE");
    }

    private int u32Reply(String what) throws TsdbException {
        int st = frame();
        if (st == 0 && bodyLen != 4)
            throw lost(Status.ERR_CORRUPT, what + " reply of " + bodyLen + " bytes");
        int v = st == 0 ? in.getInt() : 0;
        endReply();
        check(st);
        return v;
    }

    private String stringReply(String what) throws TsdbException {
        int st = frame();
        String s = null;
        if (st == 0) {
            int len = bodyLen >= 2 ? in.getShort() & 0xffff : -1;
            if (bodyLen < 2 || bodyLen != 2 + len) /* bodyLen 1 would pass the second test with len -1 */
                throw lost(Status.ERR_CORRUPT, what + " reply of " + bodyLen + " bytes");
            byte[] b = new byte[len];
            in.get(b);
            s = new String(b, StandardCharsets.UTF_8);
        }
        endReply();
        check(st);
        return s;
    }

    /**
     * Inserts values of any type, with nulls, into one series and waits until they are durable and visible. The
     * column's type must be the series' type.
     *
     * @param series the series id
     * @param timestamps ms since the epoch
     * @param values the values; as long as {@code timestamps}
     * @throws TsdbException with {@link Status#ERR_INVALID} for a type mismatch; the first error among this insert
     *     and earlier pipelined ones
     * @see #insert(long, long[], float[])
     */
    public void insertSeriesValues(long series, long[] timestamps, Column values) throws TsdbException {
        insertSeriesValues(series, timestamps, values, 0, sameLength(timestamps, values));
    }

    /**
     * Inserts {@code length} rows from position {@code offset} into one series, and waits.
     *
     * @param series the series id
     * @param timestamps ms since the epoch
     * @param values the values
     * @param offset the first row to send
     * @param length the number of rows
     * @throws TsdbException the first error among this insert and earlier pipelined ones
     */
    public void insertSeriesValues(long series, long[] timestamps, Column values, int offset, int length)
            throws TsdbException {
        insertValuesFrames(series, null, timestamps, values, offset, length);
        await();
    }

    /**
     * Inserts values of several series, one series id per row, and waits. Every series must have the column's
     * type.
     *
     * @param series the series id of each row
     * @param timestamps ms since the epoch
     * @param values the values
     * @throws TsdbException with {@link Status#ERR_INVALID} for a type mismatch; the first error among this insert
     *     and earlier pipelined ones
     */
    public void insertValues(long[] series, long[] timestamps, Column values) throws TsdbException {
        insertValues(series, timestamps, values, 0, sameLength(series, timestamps, values));
    }

    /**
     * Inserts {@code length} rows from position {@code offset}, one series id per row, and waits.
     *
     * @param series the series id of each row
     * @param timestamps ms since the epoch
     * @param values the values
     * @param offset the first row to send
     * @param length the number of rows
     * @throws TsdbException the first error among this insert and earlier pipelined ones
     */
    public void insertValues(long[] series, long[] timestamps, Column values, int offset, int length)
            throws TsdbException {
        insertValuesFrames(0, Objects.requireNonNull(series, "series"), timestamps, values, offset, length);
        await();
    }

    /**
     * Sends an insert of typed values into one series without waiting; see
     * {@link #insertAsync(long, long[], float[])}. The arrays may be reused as soon as this returns.
     *
     * @param series the series id
     * @param timestamps ms since the epoch
     * @param values the values
     * @throws TsdbException on a connection failure
     */
    public void insertSeriesValuesAsync(long series, long[] timestamps, Column values) throws TsdbException {
        insertSeriesValuesAsync(series, timestamps, values, 0, sameLength(timestamps, values));
    }

    /**
     * Sends {@code length} typed rows from position {@code offset} into one series without waiting.
     *
     * @param series the series id
     * @param timestamps ms since the epoch
     * @param values the values
     * @param offset the first row to send
     * @param length the number of rows
     * @throws TsdbException on a connection failure
     */
    public void insertSeriesValuesAsync(long series, long[] timestamps, Column values, int offset, int length)
            throws TsdbException {
        insertValuesFrames(series, null, timestamps, values, offset, length);
    }

    /**
     * Sends an insert of typed values of several series, one series id per row, without waiting.
     *
     * @param series the series id of each row
     * @param timestamps ms since the epoch
     * @param values the values
     * @throws TsdbException on a connection failure
     */
    public void insertValuesAsync(long[] series, long[] timestamps, Column values) throws TsdbException {
        insertValuesAsync(series, timestamps, values, 0, sameLength(series, timestamps, values));
    }

    /**
     * Sends {@code length} typed rows from position {@code offset}, one series id per row, without waiting.
     *
     * @param series the series id of each row
     * @param timestamps ms since the epoch
     * @param values the values
     * @param offset the first row to send
     * @param length the number of rows
     * @throws TsdbException on a connection failure
     */
    public void insertValuesAsync(long[] series, long[] timestamps, Column values, int offset, int length)
            throws TsdbException {
        insertValuesFrames(0, Objects.requireNonNull(series, "series"), timestamps, values, offset, length);
    }

    private void insertValuesFrames(long series, long[] many, long[] ts, Column col, int off, int n)
            throws TsdbException {
        insertValuesFrames(series, many, ts, col, off, n, 0);
    }

    /** Inserts typed values into one series with explicit write flags ({@code 0} or {@link LossyConfig#WRITE_EXACT}). */
    public void insertSeriesValuesEx(long series, long[] timestamps, Column values, int writeFlags)
            throws TsdbException {
        Objects.requireNonNull(timestamps, "timestamps");
        insertValuesFrames(series, null, timestamps, values, 0, timestamps.length, writeFlags);
        await();
    }

    /** Inserts typed values into one series bypassing lossy rounding ({@link LossyConfig#WRITE_EXACT}). */
    public void insertSeriesValuesExact(long series, long[] timestamps, Column values) throws TsdbException {
        insertSeriesValuesEx(series, timestamps, values, LossyConfig.WRITE_EXACT);
    }

    private void insertValuesFrames(long series, long[] many, long[] ts, Column col, int off, int n, int writeFlags)
            throws TsdbException {
        if ((writeFlags & ~LossyConfig.WRITE_EXACT) != 0)
            throw new TsdbException(Status.ERR_INVALID, "invalid write flags", null);
        int exactFlag = 0;
        if ((writeFlags & LossyConfig.WRITE_EXACT) != 0) {
            if (serverVersion < 17)
                throw new TsdbException(Status.ERR_INVALID, "TSDB_EXACT requires protocol 17", null);
            exactFlag = Protocol.EXACT;
        }
        Objects.requireNonNull(ts, "timestamps");
        Objects.requireNonNull(col, "values");
        Objects.checkFromIndexSize(off, n, ts.length);
        Objects.checkFromIndexSize(off, n, col.size());
        long one = checkIds(series, many, off, n);
        ready();
        if (n > 0 && packing()) {
            for (int sent = 0; sent < n;) {
                int m = Math.min(n - sent, INSERT_FRAME_ROWS);
                room();
                sendPacked(one, many, ts, col, off + sent, m, exactFlag);
                pending++;
                sent += m;
            }
            return;
        }
        ValueType type = col.type();
        int sent = 0;
        do { /* one frame even for zero rows, as the C client */
            int m = Math.min(n - sent, INSERT_FRAME_ROWS);
            byte[] valid = Values.validity(col, off + sent, m);
            long end = Protocol.VALUES_HEADER + Protocol.IDEMP_HEADER + (long) m * (Long.BYTES + type.width)
                    + (valid != null ? valid.length : 0);
            int pad = many != null ? (int) (-end & 7) : 0;
            room();
            long seq = takeSeq();
            begin(Protocol.OP_INSERT_VALUES, end + pad + (many != null ? (long) m * Long.BYTES : 0));
            out.putInt(m).put((byte) type.code)
                    .put((byte) (Protocol.IDEMP | exactFlag | (valid != null ? Protocol.VALID : 0)))
                    .putShort((short) 0).putLong(one).putLong(seq).putInt(0).putInt(0);
            putLongs(ts, off + sent, m);
            putColumn(col, off + sent, m);
            if (valid != null)
                putBytes(valid);
            if (many != null) {
                putZeros(pad);
                putLongs(many, off + sent, m);
            }
            send();
            pending++;
            sent += m;
        } while (sent < n);
    }

    /**
     * Whether inserts go packed: compression on, zstd available, and a server that reads them (every server the
     * client connects to does).
     */
    private boolean packing() throws TsdbException {
        if (zlevel == 0 || noZstd)
            return false;
        if (zstd == null && (zstd = Compressor.create()) == null) {
            noZstd = true;
            return false;
        }
        return true;
    }

    /** One packed frame of rows {@code [off, off + m)}: reshape, compress, send. */
    private void sendPacked(long one, long[] many, long[] ts, Column col, int off, int m, int exactFlag)
            throws TsdbException {
        byte[] valid = Values.validity(col, off, m);
        long bound = Pack.rawBound(m, col.type(), valid != null, many != null);
        if (raw.length < bound)
            raw = new byte[(int) bound];
        int len = Pack.reshape(ts, col, many, off, m, valid, raw, packScratch);
        int hdrBytes = Protocol.HEADER + Protocol.VALUES_HEADER + Protocol.IDEMP_HEADER + 4;
        if (outKeptLen > 0)
            spillOutKept();
        long seq = takeSeq();
        int z;
        try {
            z = zstd.compressInto(raw, len, zlevel, out, hdrBytes, out.capacity() - hdrBytes);
        } catch (RuntimeException e) { /* ZstdException: only when out of memory */
            throw new TsdbException(Status.ERR_NOMEM, "zstd", e);
        }
        int flags = Protocol.IDEMP | Protocol.PACKED | exactFlag | (valid != null ? Protocol.VALID : 0);
        if (z >= 0) {
            begin(Protocol.OP_INSERT_VALUES, Protocol.VALUES_HEADER + Protocol.IDEMP_HEADER + 4 + (long) z);
            out.putInt(m).put((byte) col.type().code).put((byte) flags);
            out.putShort((short) 0).putLong(one).putLong(seq).putInt(0).putInt(0).putInt(len);
            out.position(hdrBytes + z);
            send();
            return;
        }
        try {
            z = zstd.compress(raw, len, zlevel);
        } catch (RuntimeException e) { /* ZstdException: only when out of memory */
            throw new TsdbException(Status.ERR_NOMEM, "zstd", e);
        }
        begin(Protocol.OP_INSERT_VALUES, Protocol.VALUES_HEADER + Protocol.IDEMP_HEADER + 4 + (long) z);
        out.putInt(m).put((byte) col.type().code).put((byte) flags);
        out.putShort((short) 0).putLong(one).putLong(seq).putInt(0).putInt(0).putInt(len);
        putBytes(zstd.out(), z);
        send();
    }

    /**
     * Returns the points of a series of any type in {@code [start, end)}, oldest first, with nulls.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @return the points
     * @throws TsdbException if the query fails, or {@link Status#ERR_NOMEM} if the result does not fit in one array
     */
    public ValuePoints queryValues(long series, long start, long end) throws TsdbException {
        return queryValues(series, start, end, Order.ASC, 0);
    }

    /**
     * Returns the points of a series of any type in {@code [start, end)}, in the given order, at most {@code limit}
     * of them, with nulls. An unknown series gives no points (as a float32 column).
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param order oldest or newest first
     * @param limit the most points to return; 0 for all
     * @return the points
     * @throws TsdbException if the query fails, or {@link Status#ERR_NOMEM} if the result does not fit in one array
     */
    public ValuePoints queryValues(long series, long start, long end, Order order, long limit) throws TsdbException {
        if (!opts.reconnectOptions().isEnabled())
            return queryValuesDirect(series, start, end, new QueryOptions(order, limit));
        return readWithReconnect(() -> queryValuesDirect(series, start, end, new QueryOptions(order, limit)));
    }

    /**
     * Returns the points of a series of any type in {@code [start, end)} using the given {@link QueryOptions}: with
     * {@link QueryOptions#filter} only those whose value matches (the limit counts matching points).
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param queryOpts order, limit and filter
     * @return the points
     * @throws TsdbException as {@link #queryValues(long, long, long, Order, long)}, or {@link Status#ERR_INVALID} for
     *     a filter the series' type does not allow or a server older than protocol version 18
     */
    public ValuePoints queryValues(long series, long start, long end, QueryOptions queryOpts) throws TsdbException {
        Objects.requireNonNull(queryOpts, "queryOpts");
        return readWithReconnect(() -> queryValuesDirect(series, start, end, queryOpts));
    }

    private ValuePoints queryValuesDirect(long series, long start, long end, QueryOptions q) throws TsdbException {
        ValueCollector c = new ValueCollector();
        values(series, start, end, q, c);
        if (c.overflow)
            throw new TsdbException(Status.ERR_NOMEM, "more points than one array holds; stream them with queryValues",
                    null);
        if (c.mixed)
            throw new TsdbException(Status.ERR_CORRUPT, "chunks of different value types", null);
        return c.result();
    }

    /**
     * Streams the points of a series of any type in {@code [start, end)}, oldest first, chunk by chunk.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param consumer receives the chunks
     * @return {@code true} if every point was delivered, {@code false} if the consumer stopped early
     * @throws TsdbException if the query fails
     */
    public boolean queryValues(long series, long start, long end, ValuesConsumer consumer) throws TsdbException {
        return queryValues(series, start, end, Order.ASC, 0, consumer);
    }

    /**
     * Streams the points of a series of any type in {@code [start, end)}, in the given order, at most {@code limit}
     * of them, in chunks of up to 16384 points. As with {@link #queryRaw(long, long, long, Order, long, RawConsumer)},
     * stopping early still reads the rest of the stream.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param order oldest or newest first
     * @param limit the most points to return; 0 for all
     * @param consumer receives the chunks
     * @return {@code true} if every point was delivered, {@code false} if the consumer stopped early
     * @throws TsdbException if the query fails
     */
    public boolean queryValues(long series, long start, long end, Order order, long limit, ValuesConsumer consumer)
            throws TsdbException {
        return queryValues(series, start, end, new QueryOptions(order, limit), consumer);
    }

    /**
     * As {@link #queryValues(long, long, long, Order, long, ValuesConsumer)} using the given {@link QueryOptions}.
     *
     * @param series the series id
     * @param start the first timestamp included
     * @param end the first timestamp excluded
     * @param queryOpts order, limit and filter
     * @param consumer receives the chunks
     * @return {@code true} if every point was delivered, {@code false} if the consumer stopped early
     * @throws TsdbException if the query fails
     */
    public boolean queryValues(long series, long start, long end, QueryOptions queryOpts, ValuesConsumer consumer)
            throws TsdbException {
        Objects.requireNonNull(consumer, "consumer");
        Objects.requireNonNull(queryOpts, "queryOpts");
        return values(series, start, end, queryOpts, (b, type, n, valid) -> {
            if (n == 0)
                return true;
            if (chunkTs.length < n)
                chunkTs = new long[n];
            if (chunkColumn == null || chunkColumn.type() != type || chunkColumn.capacity() < n)
                chunkColumn = Column.allocate(type, Math.max(n, chunkTs.length));
            getLongs(b, chunkTs, 0, n);
            Values.get(b, chunkColumn, 0, n);
            chunkNulls.clear();
            chunkColumn.nulls = chunkNulls;
            if (valid)
                Values.getValidity(b, chunkColumn, 0, n);
            if (chunkNulls.isEmpty())
                chunkColumn.nulls = null;
            chunkColumn.size = n;
            return consumer.accept(chunkTs, chunkColumn, n);
        });
    }

    /** Takes one chunk of a QUERY_VALUES reply: n timestamps at the buffer's position, n values, the bitmap. */
    private interface ValueSink {
        boolean chunk(ByteBuffer b, ValueType type, int n, boolean valid);
    }

    /** The most rows a result of typed values holds, the largest Java array; a test lowers it. */
    static volatile int collectLimit = Integer.MAX_VALUE - 8;

    /** Collects a QUERY_VALUES reply into growing arrays. */
    private static final class ValueCollector implements ValueSink {
        long[] ts = EMPTY_LONGS;
        Column col;
        int n;
        boolean overflow, mixed;

        @Override
        public boolean chunk(ByteBuffer b, ValueType type, int k, boolean valid) {
            if (col == null) {
                col = Column.allocate(type, 0);
            } else if (col.type() != type) {
                mixed = true;
                return false;
            }
            if (k > ts.length - n) {
                int limit = collectLimit;
                if ((long) n + k > limit) {
                    overflow = true;
                    return false;
                }
                int cap = (int) Math.min(Math.max((long) ts.length * 2, (long) n + k), limit);
                ts = Arrays.copyOf(ts, cap);
                col.grow(cap);
            }
            getLongs(b, ts, n, k);
            Values.get(b, col, n, k);
            if (valid)
                Values.getValidity(b, col, n, k);
            n += k;
            col.size = n;
            return true;
        }

        ValuePoints result() {
            if (col == null)
                col = Column.allocate(ValueType.FLOAT32, 0);
            if (col.capacity() != n)
                col.grow(n);
            return new ValuePoints(n == ts.length ? ts : Arrays.copyOf(ts, n), col);
        }
    }

    private boolean values(long series, long start, long end, QueryOptions q, ValueSink sink) throws TsdbException {
        request();
        return valuesStream(Protocol.OP_QUERY_VALUES, series, start, end, q, 0, sink);
    }

    /** QUERY_VALUES, or QUERY_LTTB with {@code threshold}, and its chunks. */
    private boolean valuesStream(byte op, long series, long start, long end, QueryOptions q, long threshold,
                                 ValueSink sink) throws TsdbException {
        rowsSend(op, series, start, end, threshold, q.order(), q.limit(), q.filter());
        return valuesRead(op == Protocol.OP_QUERY_LTTB ? "QUERY_LTTB" : "QUERY_VALUES", sink);
    }

    /** The chunks of a QUERY_VALUES, QUERY_LTTB or QUERY_RESAMPLE reply. */
    private boolean valuesRead(String what, ValueSink sink) throws TsdbException {
        boolean stopped = false;
        RuntimeException thrown = null;
        for (;;) {
            int st = frame();
            if (bodyLen == 0 && st != 0) { /* not produced by tsdbd today, but cheap to accept */
                endReply();
                throw error(st);
            }
            int p = in.position();
            ValueType type = bodyLen >= 8 ? ValueType.of(in.get(p + 1)) : null;
            int n = bodyLen >= 8 ? in.getInt(p + 4) : -1;
            boolean valid = bodyLen >= 8 && (in.get(p + 2) & Protocol.VALID) != 0;
            if (type == null || n < 0
                    || bodyLen != 8 + (long) n * (Long.BYTES + type.width) + (valid ? (n + 7) / 8 : 0))
                throw lost(Status.ERR_CORRUPT, what + " chunk of " + bodyLen + " bytes");
            boolean last = in.get(p) != 0;
            in.position(p + 8);
            if (!stopped) {
                try {
                    stopped = !sink.chunk(in, type, n, valid);
                } catch (RuntimeException e) {
                    thrown = e;
                    stopped = true;
                } catch (Error e) {
                    lost(Status.ERR_IO, "consumer failed");
                    throw e;
                }
            }
            if (!last) {
                in.position(bodyEnd);
                continue;
            }
            endReply();
            if (thrown != null)
                throw thrown;
            check(st);
            return !stopped;
        }
    }

    // ------------------------------------------------------------ many series

    /*
     * Many series in one request, as tsdbc_query_multi in client/tsdb_client.c sends them.
     * QUERY_MULTI carries the single op's payload once, as a template with series 0xffffffffffffffff, and the series (with
     * per-series starts, ends and intervals) as arrays; a list longer than MULTI_MAX_SERIES goes in successive
     * requests, and the indexes run on. The reply is the single op's frames for every series in index order, each
     * with the series' index before the body, then an END frame. A caller that stops early sends CANCEL (with the
     * id of the query it stops, so it takes no id of its own) and reads the reply to its END.
     *
     * Calendar periods in a zone other than UTC become one union of UTC bounds: two VALUES probes give the first and
     * last row of every series, and the server trims the union per series (TRIM_LO, TRIM_HI) as the single call
     * computes bounds over the rows of one. Where the union is too long for one frame, or where TWA's closed range
     * sides differ between series, the series go one by one through the single calls.
     */

    private static final int K_VALUES = 0, K_LTTB = 1, K_BUCKETS = 2, K_SPREAD = 3, K_TWA = 4,
            K_FIRST_LAST = 5, K_RESAMPLE = 6;
    private static final long[] NO_BOUNDS = new long[0];
    /* a union of local bounds longer than this goes series by series (the frame needs room for the series list) */
    private static final int MULTI_MAX_UNION = (Protocol.MAX_FRAME - (8 << 20)) / Long.BYTES;

    /** One query over many series, as the caller gave it. */
    private static final class MultiQ {
        final int kind;
        final long start, end;
        Order order = Order.ASC;
        long limit;
        boolean approximate;
        ValueFilter filter;
        TwaOptions twa = TwaOptions.step();
        ResampleOptions resample = ResampleOptions.previous();
        long threshold;
        Buckets buckets = Buckets.one();

        MultiQ(int kind, long start, long end) {
            this.kind = kind;
            this.start = start;
            this.end = end;
        }

        MultiQ with(QueryOptions o) {
            Objects.requireNonNull(o, "queryOpts");
            order = o.order();
            limit = o.limit();
            approximate = o.approximate();
            filter = o.filter();
            return this;
        }

        QueryOptions options() {
            return new QueryOptions(order, limit, approximate, filter);
        }

        /** Whether the reply is chunks of rows, as QUERY_VALUES answers, and not buckets. */
        boolean rows() {
            return kind == K_VALUES || kind == K_LTTB || kind == K_RESAMPLE;
        }
    }

    /** What a multi reply hands on; false from any method stops the query (CANCEL). */
    private interface MultiSink {
        /** Rows of VALUES or LTTB for series {@code ix}, at the buffer's position (also an empty chunk). */
        default boolean chunk(int ix, ByteBuffer b, ValueType type, int n, boolean valid) {
            return true;
        }

        /** The bucket reply of series {@code ix}: {@code n} rows at the buffer's position. */
        default boolean body(int ix, int n) {
            return true;
        }

        /** Series {@code ix} is complete, with this status. */
        boolean end(int ix, int status);
    }

    /** The rows of one bucket kind, read from the reply buffer, and the single call for local periods. */
    private interface BucketKind<T> {
        T read();

        List<T> single(long series, long start, long end, Group g, MultiQ q) throws TsdbException;
    }

    private final BucketKind<Bucket> bucketKind = new BucketKind<>() {
        public Bucket read() {
            return readBucket();
        }

        public List<Bucket> single(long s, long start, long end, Group g, MultiQ q) throws TsdbException {
            return queryGroup(s, start, end, g, q.options());
        }
    };

    private final BucketKind<SpreadBucket> spreadKind = new BucketKind<>() {
        public SpreadBucket read() {
            return new SpreadBucket(readBucket(), in.getDouble(), in.getDouble(), in.getDouble(), in.getDouble(),
                    in.getDouble());
        }

        public List<SpreadBucket> single(long s, long start, long end, Group g, MultiQ q) throws TsdbException {
            return querySpreadGroup(s, start, end, g, q.options());
        }
    };

    private final BucketKind<FirstLastBucket> firstLastKind = new BucketKind<>() {
        public FirstLastBucket read() {
            return new FirstLastBucket(readBucket(), in.getLong(), in.getLong(), in.getDouble(), in.getDouble(),
                    in.getLong(), in.getLong());
        }

        public List<FirstLastBucket> single(long s, long start, long end, Group g, MultiQ q) throws TsdbException {
            return queryFirstLastGroup(s, start, end, g, q.options());
        }
    };

    private final BucketKind<TwaBucket> twaKind = new BucketKind<>() {
        public TwaBucket read() {
            return new TwaBucket(in.getLong(), in.getDouble(), in.getDouble(), in.getLong(), in.getLong());
        }

        public List<TwaBucket> single(long s, long start, long end, Group g, MultiQ q) throws TsdbException {
            return queryTwaGroup(s, start, end, g, q.twa);
        }
    };

    /**
     * The rows of every series in {@code series} over {@code [start, end)}, as {@link #queryValues(long, long, long)}
     * gives them for one, in one request.
     *
     * @param series the series ids; an id may come more than once, an unknown id has no rows
     * @param start the first timestamp included, ms
     * @param end the first timestamp excluded, ms
     * @return one result per series, in the order of {@code series}
     * @throws TsdbException as {@link #queryValuesMulti(long[], long, long, Order, long, MultiOptions)}
     */
    public List<SeriesResult<ValuePoints>> queryValuesMulti(long[] series, long start, long end)
            throws TsdbException {
        return queryValuesMulti(series, start, end, Order.ASC, 0, MultiOptions.defaults());
    }

    /**
     * The rows of every series in {@code series} over {@code [start, end)} (or each series' own range from
     * {@code m}), as {@link #queryValues(long, long, long, Order, long)} gives them for one, in one request.
     *
     * <p>Each series has its rows or the error the single call would give for it. Every series of one request reads
     * the same instant of each volume, so an insert is seen in all of them or in none. Lists longer than 65,536
     * series go in several requests.
     *
     * @param series the series ids; an id may come more than once, an unknown id has no rows
     * @param start the first timestamp included, ms
     * @param end the first timestamp excluded, ms
     * @param order the order of each series' rows
     * @param limit rows per series at most (0: all)
     * @param m threads, a cap on all rows, per-series ranges
     * @return one result per series, in the order of {@code series}
     * @throws TsdbException {@link Status#ERR_TOO_MANY_BUCKETS} past {@code m.maxRows()} rows in all, or a connection error
     */
    public List<SeriesResult<ValuePoints>> queryValuesMulti(long[] series, long start, long end, Order order,
                                                            long limit, MultiOptions m) throws TsdbException {
        return queryValuesMulti(series, start, end, new QueryOptions(order, limit), m);
    }

    /**
     * The rows of every series in {@code series}, as {@link #queryValues(long, long, long, QueryOptions)} gives them
     * for one, in one request.
     *
     * @param series the series ids
     * @param start the first timestamp included, ms
     * @param end the first timestamp excluded, ms
     * @param queryOpts order and limit of each series' rows, and the filter
     * @param m threads, a cap on all rows, per-series ranges
     * @return one result per series, in the order of {@code series}
     * @throws TsdbException as {@link #queryValuesMulti(long[], long, long, Order, long, MultiOptions)}
     */
    public List<SeriesResult<ValuePoints>> queryValuesMulti(long[] series, long start, long end,
                                                            QueryOptions queryOpts, MultiOptions m)
            throws TsdbException {
        return rowsMulti(new MultiQ(K_VALUES, start, end).with(queryOpts), series, m);
    }

    /**
     * Every series of {@code series} on one time grid, as {@link #queryResample} gives it for one, in one request.
     *
     * @param series the series ids
     * @param start the first time of the grid
     * @param end the end of the grid, excluded
     * @param stepMs the distance between two times in ms; 0 for {@code start} alone
     * @param o the method, the longest gap, order and limit
     * @param m threads, a cap on all times, per-series ranges
     * @return one result per series, in the order of {@code series}
     * @throws TsdbException as {@link #queryValuesMulti(long[], long, long, Order, long, MultiOptions)}, or
     *     {@link Status#ERR_INVALID} for a negative step or a server older than protocol version 18
     */
    public List<SeriesResult<ValuePoints>> queryResampleMulti(long[] series, long start, long end, long stepMs,
                                                              ResampleOptions o, MultiOptions m)
            throws TsdbException {
        MultiQ q = new MultiQ(K_RESAMPLE, start, end);
        q.resample = Objects.requireNonNull(o, "options");
        if (stepMs < 0)
            throw new TsdbException(Status.ERR_INVALID, "negative step", null);
        q.buckets = Buckets.every(stepMs);
        return rowsMulti(q, series, m);
    }

    /**
     * As {@link #queryValuesMulti(long[], long, long, Order, long, MultiOptions)}, handing the rows to
     * {@code consumer} as they arrive. A consumer that returns false cancels the rest of the query.
     *
     * @param series the series ids
     * @param start the first timestamp included, ms
     * @param end the first timestamp excluded, ms
     * @param order the order of each series' rows
     * @param limit rows per series at most (0: all)
     * @param m threads, a cap on all rows, per-series ranges
     * @param consumer receives the rows and the end of each series
     * @return true if every series was read, false if the consumer stopped
     * @throws TsdbException as {@link #queryValuesMulti(long[], long, long, Order, long, MultiOptions)}
     */
    public boolean queryValuesMulti(long[] series, long start, long end, Order order, long limit, MultiOptions m,
                                    MultiValuesConsumer consumer) throws TsdbException {
        Objects.requireNonNull(consumer, "consumer");
        MultiQ q = new MultiQ(K_VALUES, start, end);
        q.order = order;
        q.limit = limit;
        checkOpts(order, limit);
        startMulti(q, series, m);
        return !multiSendAll(q, series, m, NO_BOUNDS, 0, new MultiSink() {
            @Override
            public boolean chunk(int ix, ByteBuffer b, ValueType type, int n, boolean valid) {
                if (chunkTs.length < n)
                    chunkTs = new long[n];
                if (chunkColumn == null || chunkColumn.type() != type || chunkColumn.capacity() < n)
                    chunkColumn = Column.allocate(type, Math.max(n, chunkTs.length));
                getLongs(b, chunkTs, 0, n);
                Values.get(b, chunkColumn, 0, n);
                chunkNulls.clear();
                chunkColumn.nulls = chunkNulls;
                if (valid)
                    Values.getValidity(b, chunkColumn, 0, n);
                if (chunkNulls.isEmpty())
                    chunkColumn.nulls = null;
                chunkColumn.size = n;
                return consumer.accept(ix, chunkTs, chunkColumn, n);
            }

            @Override
            public boolean end(int ix, int status) {
                return consumer.done(ix, status);
            }
        });
    }

    /**
     * LTTB of every series in {@code series}, as {@link #queryLttb(long, long, long, long, Order, long)} gives it for
     * one, in one request.
     *
     * @param series the series ids
     * @param start the first timestamp included, ms
     * @param end the first timestamp excluded, ms
     * @param threshold points per series to keep
     * @param order the order of each series' points
     * @param limit points per series at most (0: all)
     * @param m threads, a cap on all rows, per-series ranges
     * @return one result per series, in the order of {@code series}
     * @throws TsdbException as {@link #queryValuesMulti(long[], long, long, Order, long, MultiOptions)}
     */
    public List<SeriesResult<ValuePoints>> queryLttbMulti(long[] series, long start, long end, long threshold,
                                                          Order order, long limit, MultiOptions m)
            throws TsdbException {
        return queryLttbMulti(series, start, end, threshold, new QueryOptions(order, limit), m);
    }

    /**
     * LTTB of every series in {@code series}, as {@link #queryLttb(long, long, long, long, QueryOptions)} gives it for
     * one, in one request.
     *
     * @param series the series ids
     * @param start the first timestamp included, ms
     * @param end the first timestamp excluded, ms
     * @param threshold points per series to keep
     * @param queryOpts order and limit of each series' points, and the filter
     * @param m threads, a cap on all rows, per-series ranges
     * @return one result per series, in the order of {@code series}
     * @throws TsdbException as {@link #queryValuesMulti(long[], long, long, Order, long, MultiOptions)}
     */
    public List<SeriesResult<ValuePoints>> queryLttbMulti(long[] series, long start, long end, long threshold,
                                                          QueryOptions queryOpts, MultiOptions m)
            throws TsdbException {
        MultiQ q = new MultiQ(K_LTTB, start, end).with(queryOpts);
        q.threshold = threshold;
        return rowsMulti(q, series, m);
    }

    /**
     * Buckets of every series in {@code series}, as {@link #queryAgg}, {@link #queryGroup} or {@link #queryBounds}
     * give them for one, in one request.
     *
     * @param series the series ids; an id may come more than once, an unknown id has no buckets
     * @param start the first timestamp included, ms
     * @param end the first timestamp excluded, ms
     * @param b the buckets
     * @param order the order of each series' buckets
     * @param limit buckets per series at most (0: all)
     * @param m threads, a cap on all buckets, per-series ranges
     * @return one result per series, in the order of {@code series}
     * @throws TsdbException {@link Status#ERR_INVALID} for a negative
     *     {@link Buckets#every} interval, {@link Status#ERR_TOO_MANY_BUCKETS} past {@code m.maxRows()} buckets in
     *     all, or a connection error
     */
    public List<SeriesResult<List<Bucket>>> queryBucketsMulti(long[] series, long start, long end, Buckets b,
                                                              Order order, long limit, MultiOptions m)
            throws TsdbException {
        return queryBucketsMulti(series, start, end, b, new QueryOptions(order, limit, false), m);
    }

    /**
     * Buckets of every series in {@code series} using {@link QueryOptions} in one request.
     *
     * @param series the series ids
     * @param start the first timestamp included, ms
     * @param end the first timestamp excluded, ms
     * @param b the buckets
     * @param queryOpts order, limit, and approximate summary options
     * @param m threads, a cap on all buckets, per-series ranges
     * @return one result per series, in the order of {@code series}
     * @throws TsdbException as {@link #queryBucketsMulti(long[], long, long, Buckets, Order, long, MultiOptions)}
     */
    public List<SeriesResult<List<Bucket>>> queryBucketsMulti(long[] series, long start, long end, Buckets b,
                                                              QueryOptions queryOpts, MultiOptions m)
            throws TsdbException {
        MultiQ q = new MultiQ(K_BUCKETS, start, end).with(queryOpts);
        q.buckets = Objects.requireNonNull(b, "buckets");
        return bucketMulti(q, series, m, bucketKind);
    }

    /**
     * Buckets with the spread of every series in {@code series}, as {@link #querySpread} gives them for one, in one
     * request.
     *
     * @param series the series ids
     * @param start the first timestamp included, ms
     * @param end the first timestamp excluded, ms
     * @param b the buckets
     * @param order the order of each series' buckets
     * @param limit buckets per series at most (0: all)
     * @param m threads, a cap on all buckets, per-series ranges
     * @return one result per series, in the order of {@code series}
     * @throws TsdbException as {@link #queryBucketsMulti}
     */
    public List<SeriesResult<List<SpreadBucket>>> querySpreadMulti(long[] series, long start, long end, Buckets b,
                                                                   Order order, long limit, MultiOptions m)
            throws TsdbException {
        return querySpreadMulti(series, start, end, b, new QueryOptions(order, limit, false), m);
    }

    /**
     * Buckets with the spread of every series in {@code series} using {@link QueryOptions} in one request.
     *
     * @param series the series ids
     * @param start the first timestamp included, ms
     * @param end the first timestamp excluded, ms
     * @param b the buckets
     * @param queryOpts order, limit, and approximate summary options
     * @param m threads, a cap on all buckets, per-series ranges
     * @return one result per series, in the order of {@code series}
     * @throws TsdbException as {@link #queryBucketsMulti}
     */
    public List<SeriesResult<List<SpreadBucket>>> querySpreadMulti(long[] series, long start, long end, Buckets b,
                                                                   QueryOptions queryOpts, MultiOptions m)
            throws TsdbException {
        MultiQ q = new MultiQ(K_SPREAD, start, end).with(queryOpts);
        q.buckets = Objects.requireNonNull(b, "buckets");
        return bucketMulti(q, series, m, spreadKind);
    }

    /**
     * Buckets with the first and last value of every series in {@code series}, as {@link #queryFirstLast} gives them
     * for one, in one request. Protocol version 18.
     *
     * @param series the series ids
     * @param start the first timestamp included, ms
     * @param end the first timestamp excluded, ms
     * @param b the buckets
     * @param queryOpts order, limit, approximate summary options and filter
     * @param m threads, a cap on all buckets, per-series ranges
     * @return one result per series, in the order of {@code series}
     * @throws TsdbException as {@link #queryBucketsMulti}
     */
    public List<SeriesResult<List<FirstLastBucket>>> queryFirstLastMulti(long[] series, long start, long end,
                                                                         Buckets b, QueryOptions queryOpts,
                                                                         MultiOptions m) throws TsdbException {
        MultiQ q = new MultiQ(K_FIRST_LAST, start, end).with(queryOpts);
        q.buckets = Objects.requireNonNull(b, "buckets");
        return bucketMulti(q, series, m, firstLastKind);
    }

    /**
     * Time-weighted averages of every series in {@code series}, as {@link #queryTwa}, {@link #queryTwaGroup} or
     * {@link #queryTwaBounds} give them for one, in one request.
     *
     * @param series the series ids
     * @param start the first timestamp included, ms
     * @param end the first timestamp excluded, ms
     * @param b the buckets
     * @param opts the method, the longest gap, order and limit per series
     * @param m threads, a cap on all buckets, per-series ranges
     * @return one result per series, in the order of {@code series}
     * @throws TsdbException as {@link #queryBucketsMulti}
     */
    public List<SeriesResult<List<TwaBucket>>> queryTwaMulti(long[] series, long start, long end, Buckets b,
                                                             TwaOptions opts, MultiOptions m) throws TsdbException {
        MultiQ q = new MultiQ(K_TWA, start, end);
        q.twa = Objects.requireNonNull(opts, "opts");
        q.approximate = opts.approximate();
        q.buckets = Objects.requireNonNull(b, "buckets");
        return bucketMulti(q, series, m, twaKind);
    }

    /** Checks the arguments and the server's version. */
    private void startMulti(MultiQ q, long[] series, MultiOptions m) throws TsdbException {
        Objects.requireNonNull(series, "series");
        Objects.requireNonNull(m, "options");
        if (m.starts() != null && m.starts().length != series.length)
            throw new IllegalArgumentException(m.starts().length + " starts for " + series.length + " series");
        if (m.ends() != null && m.ends().length != series.length)
            throw new IllegalArgumentException(m.ends().length + " ends for " + series.length + " series");
        checkIds(0, series, 0, series.length);
        request();
        if (q.filter != null || q.kind == K_FIRST_LAST || q.kind == K_RESAMPLE)
            requireV18("this query over many series");
    }

    private List<SeriesResult<ValuePoints>> rowsMulti(MultiQ q, long[] series, MultiOptions m) throws TsdbException {
        checkOpts(q.order, q.limit);
        startMulti(q, series, m);
        List<SeriesResult<ValuePoints>> out = new ArrayList<>(series.length);
        ValueCollector[] cur = {null};
        multiSendAll(q, series, m, NO_BOUNDS, 0, new MultiSink() {
            @Override
            public boolean chunk(int ix, ByteBuffer b, ValueType type, int n, boolean valid) {
                if (cur[0] == null)
                    cur[0] = new ValueCollector();
                ValueCollector c = cur[0];
                if (!c.overflow && !c.mixed)
                    c.chunk(b, type, n, valid);
                return true;
            }

            @Override
            public boolean end(int ix, int status) {
                ValueCollector c = cur[0] != null ? cur[0] : new ValueCollector();
                cur[0] = null;
                if (status != Status.OK)
                    out.add(SeriesResult.failed(status, null));
                else if (c.overflow)
                    out.add(SeriesResult.failed(Status.ERR_NOMEM, "more points than one array holds"));
                else if (c.mixed)
                    out.add(SeriesResult.failed(Status.ERR_CORRUPT, "chunks of different value types"));
                else
                    out.add(SeriesResult.of(c.result()));
                return true;
            }
        });
        return complete(out, series.length);
    }

    private <T> List<SeriesResult<List<T>>> bucketMulti(MultiQ q, long[] series, MultiOptions m, BucketKind<T> k)
            throws TsdbException {
        if (q.kind == K_TWA)
            checkOpts(q.twa.order(), q.twa.limit());
        else
            checkOpts(q.order, q.limit);
        Buckets b = q.buckets;
        if (b.kind() == Buckets.Kind.INTERVALS && b.intervals().length != series.length)
            throw new IllegalArgumentException(b.intervals().length + " intervals for " + series.length + " series");
        if (b.kind() == Buckets.Kind.BOUNDS)
            checkBounds(b.bounds(), q.kind == K_TWA ? MAX_TWA_BOUNDS : MAX_BOUNDS);
        startMulti(q, series, m);
        if (b.kind() == Buckets.Kind.EVERY && b.interval() < 0)
            throw new TsdbException(Status.ERR_INVALID, "negative interval", null);
        List<SeriesResult<List<T>>> out = new ArrayList<>(series.length);
        if (series.length == 0)
            return out;
        if (b.kind() == Buckets.Kind.GROUP && !b.group().utc())
            multiLocal(q, series, m, k, out);
        else
            collectBuckets(q, series, m, b.kind() == Buckets.Kind.BOUNDS ? b.bounds() : NO_BOUNDS, 0, k, out);
        return complete(out, series.length);
    }

    /** Bucket replies of {@code q} for {@code series} into {@code out}. */
    private <T> void collectBuckets(MultiQ q, long[] series, MultiOptions m, long[] bounds, int trim, BucketKind<T> k,
                                    List<SeriesResult<List<T>>> out) throws TsdbException {
        @SuppressWarnings("unchecked")
        List<T>[] cur = new List[1];
        multiSendAll(q, series, m, bounds, trim, new MultiSink() {
            @Override
            public boolean body(int ix, int n) {
                @SuppressWarnings("unchecked")
                T[] rows = (T[]) new Object[n];
                for (int i = 0; i < n; i++)
                    rows[i] = k.read();
                cur[0] = Collections.unmodifiableList(Arrays.asList(rows));
                return true;
            }

            @Override
            public boolean end(int ix, int status) {
                out.add(status == Status.OK ? SeriesResult.of(cur[0] != null ? cur[0] : Collections.emptyList())
                        : SeriesResult.failed(status, null));
                cur[0] = null;
                return true;
            }
        });
    }

    /** Calendar periods in a time zone: one union of bounds, trimmed per series by the server. */
    private <T> void multiLocal(MultiQ q, long[] series, MultiOptions m, BucketKind<T> k,
                                List<SeriesResult<List<T>>> out) throws TsdbException {
        boolean twa = q.kind == K_TWA;
        long[] starts = m.starts(), ends = m.ends();
        boolean us = uniform(starts), ue = uniform(ends);
        long s0 = starts != null && starts.length > 0 ? starts[0] : q.start;
        long e0 = ends != null && ends.length > 0 ? ends[0] : q.end;
        /* buckets are cut to the rows on both sides; TWA only on open sides (a closed one is the range's edge) */
        boolean openLo = !twa || (us && s0 == Long.MIN_VALUE);
        boolean openHi = !twa || (ue && e0 == Long.MAX_VALUE);
        if (twa && ((!us && !openLo) || (!ue && !openHi))) {
            multiSingle(q, series, m, k, out);
            return;
        }
        int n = series.length;
        long[] lo = new long[n], hi = new long[n];
        Arrays.fill(lo, Long.MAX_VALUE);
        Arrays.fill(hi, Long.MIN_VALUE);
        MultiOptions pm = new MultiOptions(m.threads(), 0, starts, ends);
        for (int side = 0; side < 2; side++) {
            if (side == 0 ? !openLo : !openHi)
                continue;
            long[] edge = side == 0 ? lo : hi;
            MultiQ vq = new MultiQ(K_VALUES, q.start, q.end);
            vq.order = side == 0 ? Order.ASC : Order.DESC;
            vq.limit = 1;
            multiSendAll(vq, series, pm, NO_BOUNDS, 0, new MultiSink() {
                @Override
                public boolean chunk(int ix, ByteBuffer b, ValueType type, int c, boolean valid) {
                    if (c > 0)
                        edge[ix] = b.getLong(b.position());
                    return true;
                }

                @Override
                public boolean end(int ix, int status) {
                    return true;
                }
            });
        }
        long l = s0, h = e0 == Long.MIN_VALUE ? Long.MIN_VALUE : e0 - 1;
        if (openLo) {
            l = Long.MAX_VALUE;
            for (long v : lo)
                l = Math.min(l, v);
        }
        if (openHi) {
            h = Long.MIN_VALUE;
            for (long v : hi)
                h = Math.max(h, v);
        }
        int trim = (openLo ? Protocol.MULTI_TRIM_LO : 0) | (openHi ? Protocol.MULTI_TRIM_HI : 0);
        if (l > h && trim == 0) { /* an empty range */
            for (int i = 0; i < n; i++)
                out.add(SeriesResult.of(Collections.emptyList()));
            return;
        }
        if (l > h) {
            /* No rows anywhere, so no buckets. Each series has its own answer all the same, as from the single call: it
             * may be denied, or its type refuse the filter. A bound that no row can reach asks for those. */
            collectBuckets(q, series, m, new long[] {Long.MAX_VALUE}, trim, k, out);
            return;
        }
        long[] bounds;
        try {
            bounds = q.buckets.group().bounds(l, h == Long.MAX_VALUE ? Long.MAX_VALUE : h + 1);
        } catch (TsdbException e) {
            if (e.status() != Status.ERR_TOO_MANY_BUCKETS)
                throw e;
            bounds = null;
        }
        if (bounds == null || bounds.length > MULTI_MAX_UNION) { /* the union is too long for one frame */
            multiSingle(q, series, m, k, out);
            return;
        }
        collectBuckets(q, series, m, bounds, trim, k, out);
    }

    /** The series one by one through the single calls. */
    private <T> void multiSingle(MultiQ q, long[] series, MultiOptions m, BucketKind<T> k,
                                 List<SeriesResult<List<T>>> out) throws TsdbException {
        long rows = 0;
        for (int i = 0; i < series.length; i++) {
            long s = m.starts() != null ? m.starts()[i] : q.start;
            long e = m.ends() != null ? m.ends()[i] : q.end;
            try {
                List<T> v = k.single(series[i], s, e, q.buckets.group(), q);
                rows += v.size();
                if (m.maxRows() != 0 && rows > m.maxRows())
                    throw new TsdbException(Status.ERR_TOO_MANY_BUCKETS);
                out.add(SeriesResult.of(v));
            } catch (TsdbException x) {
                if (broken || (m.maxRows() != 0 && rows > m.maxRows()))
                    throw x;
                out.add(SeriesResult.failed(x.status(), x.getMessage()));
            }
        }
    }

    private static boolean uniform(long[] a) {
        if (a == null)
            return true;
        for (long v : a)
            if (v != a[0])
                return false;
        return true;
    }

    private <T> List<T> complete(List<T> out, int n) throws TsdbException {
        if (out.size() != n)
            throw lost(Status.ERR_CORRUPT, out.size() + " of " + n + " series answered");
        return Collections.unmodifiableList(out);
    }

    /**
     * The single op's payload for series 0xffffffffffffffff, with 0 in every field a per-series array replaces.
     * {@code bounds} (non-empty) replace the bucket form of {@code q}.
     */
    private static byte[] multiTemplate(MultiQ q, MultiOptions m, long[] bounds) {
        long start = m.starts() != null ? 0 : q.start, end = m.ends() != null ? 0 : q.end;
        Buckets b = q.buckets;
        long interval = b.kind() == Buckets.Kind.EVERY ? b.interval() : 0;
        Group g = b.kind() == Buckets.Kind.GROUP ? b.group() : null;
        byte unit = (byte) (g != null ? g.unit().code : 0);
        int count = g != null ? g.count() : 0;
        Order order = q.kind == K_TWA ? q.twa.order() : q.order;
        byte desc = (byte) (order == Order.DESC ? 1 : 0);
        long limit = q.kind == K_TWA ? q.twa.limit() : q.limit;
        int nb = bounds.length;
        ByteBuffer t = ByteBuffer.allocate(Protocol.TWA_HEADER + 32 + nb * Long.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        if (q.kind == K_RESAMPLE) {
            putResample(t, Protocol.MANY_SERIES, start, end, interval, q.resample);
            return Arrays.copyOf(t.array(), t.position());
        }
        t.putLong(Protocol.MANY_SERIES).putLong(start).putLong(end);
        switch (q.kind) {
        case K_VALUES:
            t.put(desc).putLong(limit);
            putFilter(t, q.filter);
            break;
        case K_LTTB:
            t.putLong(q.threshold).put(desc).putLong(limit);
            putFilter(t, q.filter);
            break;
        case K_TWA:
            t.put((byte) (q.twa.method() == TwaMethod.LINEAR ? 1 : 0)).put(desc).put(nb > 0 ? 0 : unit).put((byte) 0);
            t.putLong(q.twa.maxGapMs()).putLong(limit).putLong(nb > 0 || g != null ? 0 : interval);
            t.putInt(nb > 0 ? 0 : count).putInt(nb);
            t.asLongBuffer().put(bounds);
            t.position(t.position() + nb * Long.BYTES);
            break;
        default:
            if (nb > 0) {
                t.put(desc).putLong(limit).putInt(nb);
                t.asLongBuffer().put(bounds);
                t.position(t.position() + nb * Long.BYTES);
            } else {
                t.putLong(g != null ? 0 : interval).put(unit).putInt(count).put(desc).putLong(limit);
                t.putShort((short) 0); /* no zone: UTC (others come as bounds) */
            }
            int fields = (q.kind == K_SPREAD ? Protocol.SPREAD : 0)
                    | (q.kind == K_FIRST_LAST ? Protocol.QFIELDS_FIRST_LAST : 0)
                    | (q.filter != null ? Protocol.QFIELDS_FILTER : 0);
            if (fields != 0)
                t.put((byte) fields);
            putFilter(t, q.filter);
        }
        return Arrays.copyOf(t.array(), t.position());
    }

    /**
     * Sends {@code q} for {@code series} in requests of at most MULTI_MAX_SERIES and reads each reply, passing every
     * item to {@code sink} with the index into {@code series}. {@code bounds} (with {@code trim}) replace the bucket
     * form. Returns whether the sink stopped.
     */
    private boolean multiSendAll(MultiQ q, long[] series, MultiOptions m, long[] bounds, int trim, MultiSink sink)
            throws TsdbException {
        byte op;
        if (q.kind == K_VALUES)
            op = Protocol.OP_QUERY_VALUES;
        else if (q.kind == K_LTTB)
            op = Protocol.OP_QUERY_LTTB;
        else if (q.kind == K_RESAMPLE)
            op = Protocol.OP_QUERY_RESAMPLE;
        else if (q.kind == K_TWA)
            op = Protocol.OP_QUERY_TWA;
        else
            op = bounds.length > 0 ? Protocol.OP_QUERY_BOUNDS : Protocol.OP_QUERY_BUCKETS;
        byte[] t = multiTemplate(q, m, bounds);
        long[] iv = q.buckets.kind() == Buckets.Kind.INTERVALS && bounds.length == 0 && !q.rows()
                ? q.buckets.intervals() : null;
        boolean approx = q.approximate && !q.rows(); /* the rows of a series have nothing approximate */
        if (approx)
            requireV17("queryMulti(approximate)");
        int flags = (m.starts() != null ? Protocol.MULTI_PER_START : 0) | (m.ends() != null ? Protocol.MULTI_PER_END : 0)
                | (iv != null ? Protocol.MULTI_PER_INTERVAL : 0)
                | (bounds.length > 0 ? trim & (Protocol.MULTI_TRIM_LO | Protocol.MULTI_TRIM_HI) : 0)
                | (approx ? Protocol.MULTI_APPROX : 0);
        int row = q.kind == K_TWA ? Protocol.TWA_ROW : q.kind == K_SPREAD ? Protocol.SPREAD_ROW
                : q.kind == K_FIRST_LAST ? Protocol.FIRST_LAST_ROW : Protocol.BUCKET_ROW;
        int narrays = (m.starts() != null ? 1 : 0) + (m.ends() != null ? 1 : 0) + (iv != null ? 1 : 0);
        long[] rows = {0};
        for (int at = 0; at < series.length; at += Protocol.MULTI_MAX_SERIES) {
            int k = Math.min(series.length - at, Protocol.MULTI_MAX_SERIES);
            long left = 0;
            if (m.maxRows() != 0) {
                if (rows[0] >= m.maxRows())
                    throw new TsdbException(Status.ERR_TOO_MANY_BUCKETS);
                left = m.maxRows() - rows[0];
            }
            long payload = Protocol.MULTI_HEADER + (long) narrays * k * Long.BYTES + (long) k * Long.BYTES + t.length;
            if (payload > Protocol.MAX_FRAME - 5) /* bounds that no frame carries */
                throw new TsdbException(Status.ERR_TOO_MANY_BUCKETS, "a request of " + payload + " bytes", null);
            begin(Protocol.OP_QUERY_MULTI, payload);
            out.put(op).put((byte) flags).putShort((short) m.threads()).putInt(k).putLong(left).putInt(t.length)
                    .putInt(0);
            if (m.starts() != null)
                putLongs(m.starts(), at, k);
            if (m.ends() != null)
                putLongs(m.ends(), at, k);
            if (iv != null)
                putLongs(iv, at, k);
            putLongs(series, at, k);
            putBytes(t);
            send();
            if (multiRead(q.rows(), row, k, at, rows, sink))
                return true;
        }
        return false;
    }

    /**
     * Reads the reply of the QUERY_MULTI just sent for {@code n} series (indexes from {@code at}). Returns whether
     * {@code sink} stopped it (a CANCEL went out and the reply was read to its END); an error status of the END is
     * the error.
     */
    private boolean multiRead(boolean values, int row, int n, int at, long[] rows, MultiSink sink)
            throws TsdbException {
        int id = ackId, next = 0;
        boolean open = false, stopped = false, cancelSent = false;
        RuntimeException thrown = null;
        for (;;) {
            int st = frame(Protocol.MAX_FRAME + 4);
            int p = in.position(), blen = bodyLen - 4;
            if (blen < 0)
                throw lost(Status.ERR_CORRUPT, "QUERY_MULTI reply frame of " + bodyLen + " bytes");
            int ix = in.getInt(p);
            if (ix == Protocol.MULTI_END) {
                if (blen != 4 || open)
                    throw lost(Status.ERR_CORRUPT, "QUERY_MULTI END frame in the middle of a series");
                int answered = in.getInt(p + 4);
                endReply();
                if (thrown != null)
                    throw thrown;
                if (st == Status.OK) {
                    if (answered != n && !stopped)
                        throw lost(Status.ERR_CORRUPT, answered + " of " + n + " series answered without an error");
                    return stopped;
                }
                if (stopped && st == Status.ERR_STOPPED)
                    return true;
                throw error(st);
            }
            if (ix != next || ix >= n)
                throw lost(Status.ERR_CORRUPT, "QUERY_MULTI series " + Integer.toUnsignedString(ix) + " out of order"
                        + " (next " + next + " of " + n + ")");
            boolean last = true;
            if (values) {
                ValueType type = blen >= 8 ? ValueType.of(in.get(p + 5)) : null;
                int k = blen >= 8 ? in.getInt(p + 8) : -1;
                boolean valid = blen >= 8 && (in.get(p + 6) & Protocol.VALID) != 0;
                last = blen >= 8 && in.get(p + 4) != 0;
                if (type == null || k < 0
                        || blen != 8 + (long) k * (Long.BYTES + type.width) + (valid ? (k + 7) / 8 : 0)
                        || (st != Status.OK && !last))
                    throw lost(Status.ERR_CORRUPT, "QUERY_MULTI values chunk of " + blen + " bytes");
                in.position(p + 12);
                if (!stopped) {
                    try {
                        rows[0] += k;
                        stopped = !sink.chunk(at + ix, in, type, k, valid);
                        if (last && !stopped)
                            stopped = !sink.end(at + ix, st);
                    } catch (RuntimeException e) {
                        thrown = e;
                        stopped = true;
                    } catch (Error e) {
                        lost(Status.ERR_IO, "consumer failed");
                        throw e;
                    }
                }
            } else {
                int k = blen >= 4 ? in.getInt(p + 4) : -1;
                if (st != Status.OK ? blen != 0 : k < 0 || blen != 4 + (long) k * row)
                    throw lost(Status.ERR_CORRUPT, "QUERY_MULTI bucket reply of " + blen + " bytes for status " + st);
                in.position(p + 4 + (st == Status.OK ? 4 : 0));
                if (!stopped) {
                    try {
                        if (st == Status.OK) {
                            rows[0] += k;
                            stopped = !sink.body(at + ix, k);
                        }
                        if (!stopped)
                            stopped = !sink.end(at + ix, st);
                    } catch (RuntimeException e) {
                        thrown = e;
                        stopped = true;
                    } catch (Error e) {
                        lost(Status.ERR_IO, "consumer failed");
                        throw e;
                    }
                }
            }
            open = !last;
            if (last)
                next++;
            in.position(bodyEnd); /* the reply goes on: the same id until END */
            if (stopped && !cancelSent) {
                sendCancel(id);
                cancelSent = true;
            }
        }
    }

    /** CANCEL of the QUERY_MULTI or FEED_SUBSCRIBE {@code id}. It gets no reply, so it carries the id of the query it stops. */
    private void sendCancel(int id) throws TsdbException {
        if (outKeptLen > 0)
            spillOutKept();
        out.putInt(5 + Integer.BYTES).putInt(id).put(Protocol.OP_CANCEL).putInt(id);
        send();
    }

    // ------------------------------------------------------------------ the change feed (protocol 18)

    /**
     * Follows the change feed: {@code consumer} gets every write of the selected series, in the order that decides
     * last-write-wins within a volume, once a crash can no longer take the write back. The call returns when the
     * consumer answers {@code false}, or fails; it blocks this connection meanwhile, so a follower has a connection of
     * its own.
     *
     * <p>Store {@link FeedEvent#cursor()}, one per volume, with what the events were applied to, and pass them all in
     * {@link FeedOptions#cursors} to go on after a restart. Delivery is at least once: what follows the stored position
     * comes again, with the same numbers. That does no harm to a series with unique timestamps. For any other series,
     * store the position in the same transaction as what the event did ({@link FeedEvent}).
     *
     * <p>A {@link FeedEvent.Kind#POSITION} of every volume comes first of all. After that one comes about once a second
     * for each volume whose position moved, also while events flow, and every 5 seconds while nothing is written: a
     * request timeout has to be longer than that. Nothing is subscribed again by itself after a lost connection. The
     * feed has to be on ({@code tsdb DIR feed enable}); who follows a series needs the right to read it.
     *
     * <pre>{@code
     * client.feed(FeedOptions.defaults().cursors(stored), ev -> {
     *     if (ev.kind() == FeedEvent.Kind.END)
     *         return true;            // this volume stopped with ev.status(); keep its stored position
     *     transaction(() -> {
     *         apply(ev);              // nothing to do for a POSITION
     *         store(ev.cursor());     // under its volume()
     *     });
     *     return true;
     * });
     * }</pre>
     *
     * @param options what to follow and from where
     * @param consumer gets the events
     * @throws TsdbException with the status of the last volume's {@link FeedEvent.Kind#END} once every volume has
     *     ended; {@link Status#ERR_UNAVAILABLE} when the server stops; {@link Status#ERR_NOMEM} over the server's
     *     {@code --feed-streams}; {@link Status#ERR_INVALID} from a server older than protocol 18
     */
    public void feed(FeedOptions options, FeedConsumer consumer) throws TsdbException {
        feedSlot(null, options, consumer);
    }

    /**
     * Follows the change feed resuming from durable slot {@code slot} (protocol 19; {@code slot == null} is identical
     * to {@link #feed}).
     *
     * @param slot durable slot name, or null
     * @param options what to follow and from where
     * @param consumer gets the events
     * @throws TsdbException on server or protocol error
     */
    public void feedSlot(String slot, FeedOptions options, FeedConsumer consumer) throws TsdbException {
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(consumer, "consumer");
        byte[] slotBytes;
        if (slot != null) {
            slotBytes = utf8(slot, "slot");
            if (slotBytes.length == 0 || slotBytes.length > 128)
                throw new IllegalArgumentException("slot name must be 1..128 bytes");
        } else {
            slotBytes = new byte[0];
        }
        long[] ids = options.series();
        int[] volumes = options.volumes();
        List<Selector> selectors = options.selectors();
        List<FeedCursor> cursors = options.cursors();
        if (ids.length > Protocol.FEED_MAX_IDS || selectors.size() > Protocol.FEED_MAX_SELECTORS)
            throw new IllegalArgumentException("a subscription takes at most " + Protocol.FEED_MAX_IDS + " ids and "
                    + Protocol.FEED_MAX_SELECTORS + " selectors");
        List<byte[]> texts = new ArrayList<>(selectors.size());
        long payload = 24 + 24L * cursors.size() + 8L * ids.length + 4L * volumes.length + slotBytes.length;
        for (Selector s : selectors) {
            byte[] t = utf8(s.text(), "selector");
            if (s.kind() == Selector.Kind.UNKNOWN || t.length > Protocol.FEED_MAX_PATTERN)
                throw new IllegalArgumentException("selector " + s + " is of an unknown kind or longer than "
                        + Protocol.FEED_MAX_PATTERN + " bytes");
            texts.add(t);
            payload += 4 + t.length;
        }
        request();
        requireV18("the change feed");
        if (slotBytes.length > 0 || options.replicaOk())
            requireV19(slotBytes.length > 0 ? "durable change-feed slots" : "REPLICA_OK change-feed streaming");
        begin(Protocol.OP_FEED_SUBSCRIBE, payload);
        int flags = (options.fromOldest() ? 1 : 0) | (options.replicaOk() ? 2 : 0);
        out.putInt(flags).putInt(volumes.length).putInt(ids.length).putInt(selectors.size())
                .putInt(cursors.size()).putInt(slotBytes.length);
        for (FeedCursor c : cursors)
            c.put(space(FeedCursor.BYTES));
        putLongs(ids, 0, ids.length);
        for (int v : volumes)
            space(Integer.BYTES).putInt(v);
        for (int i = 0; i < texts.size(); i++) {
            byte[] t = texts.get(i);
            space(4).put((byte) selectors.get(i).code()).put((byte) 0).putShort((short) t.length);
            putBytes(t);
        }
        if (slotBytes.length > 0)
            putBytes(slotBytes);
        send();
        feedRead(consumer);
    }

    /** The output buffer with room for {@code n} more bytes of the request being written. */
    private ByteBuffer space(int n) throws TsdbException {
        if (out.remaining() < n)
            send();
        return out;
    }

    /** The event frames of the FEED_SUBSCRIBE just sent, up to the one that ends the stream. */
    private void feedRead(FeedConsumer consumer) throws TsdbException {
        int id = ackId;
        boolean stopped = false;
        RuntimeException thrown = null;
        Map<Long, String> names = new HashMap<>();
        for (;;) {
            int st = frame();
            if (st != Status.OK) {
                endReply();
                if (thrown != null)
                    throw thrown;
                if (stopped)
                    return;
                throw error(st);
            }
            if (!stopped) {
                FeedEvent ev = feedEvent(names);
                try {
                    stopped = ev != null && !consumer.accept(ev);
                } catch (RuntimeException e) {
                    thrown = e;
                    stopped = true;
                } catch (Error e) {
                    lost(Status.ERR_IO, "consumer failed");
                    throw e;
                }
                if (stopped)
                    sendCancel(id);
            }
            in.position(bodyEnd); /* the stream goes on under the same id */
        }
    }

    /** The event of the frame at the buffer's position; null for one the caller does not see (a name, a later kind). */
    private FeedEvent feedEvent(Map<Long, String> names) throws TsdbException {
        int p = in.position(), left = bodyLen - Protocol.FEED_EVENT;
        if (left < 0)
            throw lost(Status.ERR_CORRUPT, "feed event of " + bodyLen + " bytes");
        int kind = in.get(p);
        int origRaw = in.get(p + 1) & 0xff;
        FeedEvent.Origin origin = FeedEvent.Origin.of(origRaw & 0x0f);
        int slotFlags = (origRaw >>> 4) & 0x0f;
        int flags = in.get(p + 3) & 0xff;
        FeedCursor at = new FeedCursor(in.getLong(p + 16), in.getLong(p + 24), in.getInt(p + 8), in.getInt(p + 4));
        long groupLast = in.getLong(p + 32), commit = in.getLong(p + 40), series = in.getLong(p + 48);
        int status = in.getInt(p + 12), q = p + Protocol.FEED_EVENT;
        in.position(q);
        FeedEvent.Kind k;
        long start = 0, end = 0;
        ValuePoints rows = null;
        int want = 0;
        switch (kind) {
        case 1 -> {
            k = FeedEvent.Kind.ROWS;
            ValueType type = left >= 8 ? ValueType.of(in.get(q + 1)) : null;
            boolean valid = left >= 8 && (in.get(q + 2) & Protocol.VALID) != 0;
            int n = left >= 8 ? in.getInt(q + 4) : -1;
            if (type == null || (in.get(p + 2) & 0xff) != (in.get(q + 1) & 0xff) || n < 0 || series == 0
                    || left != 8 + (long) n * (Long.BYTES + type.width) + (valid ? (n + 7) / 8 : 0))
                throw lost(Status.ERR_CORRUPT, "feed rows of " + left + " bytes");
            in.position(q + 8);
            ValueCollector c = new ValueCollector();
            c.chunk(in, type, n, valid);
            rows = c.result();
            want = left;
        }
        case 2 -> {
            if (series == 0)
                throw lost(Status.ERR_CORRUPT, "feed delete without a series");
            k = FeedEvent.Kind.DELETE;
            want = 16;
        }
        case 3 -> {
            k = FeedEvent.Kind.RETENTION;
            want = 8;
        }
        case 4 -> {
            k = FeedEvent.Kind.DROP;
            want = 8;
        }
        case 5 -> k = FeedEvent.Kind.END;
        case 6 -> {
            if (series == 0)
                throw lost(Status.ERR_CORRUPT, "a feed name without a series");
            byte[] b = new byte[left];
            in.get(b);
            names.putIfAbsent(series, new String(b, StandardCharsets.UTF_8));
            return null;
        }
        case 8 -> k = FeedEvent.Kind.POSITION;
        default -> {
            return null; /* of a later version */
        }
        }
        if (left != want)
            throw lost(Status.ERR_CORRUPT, "feed event " + k + " of " + left + " bytes");
        if (k == FeedEvent.Kind.DELETE) {
            start = in.getLong(q);
            end = in.getLong(q + 8);
        } else if (k == FeedEvent.Kind.RETENTION) {
            start = in.getLong(q);
        } else if (k == FeedEvent.Kind.DROP) {
            end = in.getLong(q);
        }
        String name = series == 0 ? null : names.get(series);
        if (series != 0 && name == null) /* the server names a series before its first event */
            throw lost(Status.ERR_CORRUPT, "a feed event of a series without a name");
        boolean write = k == FeedEvent.Kind.ROWS || k == FeedEvent.Kind.DELETE;
        return new FeedEvent(k, write ? origin : null, at, groupLast, commit, series, name, rows, start, end,
                k == FeedEvent.Kind.END ? status : 0, series == 0 ? 0 : flags, slotFlags);
    }

    /**
     * The change feed of every volume: whether it is on, what it keeps and its newest event (protocol 18).
     *
     * @return one entry per volume
     * @throws TsdbException with {@link Status#ERR_INVALID} from a server older than protocol 18
     */
    public List<FeedInfo> feedInfo() throws TsdbException {
        return readWithReconnect(() -> {
            request();
            requireV18("the change feed");
            begin(Protocol.OP_FEED_INFO, 0);
            send();
            int st = frame();
            List<FeedInfo> l = new ArrayList<>();
            if (st == Status.OK) {
                int p = in.position(), n = bodyLen >= 8 ? in.getInt(p) : -1;
                if (n < 0 || bodyLen != 8 + (long) n * Protocol.FEED_INFO_REC)
                    throw lost(Status.ERR_CORRUPT, "FEED_INFO reply of " + bodyLen + " bytes");
                for (int i = 0, r = p + 8; i < n; i++, r += Protocol.FEED_INFO_REC)
                    l.add(new FeedInfo(in.getInt(r), in.getInt(r + 4) != 0, in.getLong(r + 8), in.getLong(r + 16),
                            in.getLong(r + 24), in.getInt(r + 32), in.getInt(r + 36), in.getLong(r + 40),
                            in.getLong(r + 48), in.getLong(r + 56)));
            }
            endReply();
            check(st);
            return l;
        });
    }

    /**
     * Creates (or with {@link FeedSlotSpec#RESET}, resets) a durable change-feed slot (protocol 19).
     *
     * @param spec slot specification
     * @param flags {@link FeedSlotSpec#ALL_VOLUMES}, {@link FeedSlotSpec#RESET}
     * @return initial per-volume cursors
     * @throws TsdbException on server or protocol error
     */
    public List<FeedCursor> feedSlotCreate(FeedSlotSpec spec, int flags) throws TsdbException {
        Objects.requireNonNull(spec, "spec");
        byte[] nb = utf8(spec.name(), "slot name");
        byte[] ob = spec.owner() == null ? new byte[0] : utf8(spec.owner(), "slot owner");
        if (nb.length == 0 || nb.length > 128 || ob.length > 128)
            throw new IllegalArgumentException("invalid slot name or owner length");
        int[] vols = spec.volumes();
        int f = flags;
        if (vols == null || vols.length == 0) {
            vols = new int[0];
            f |= FeedSlotSpec.ALL_VOLUMES;
        }
        int pad = (8 - ((nb.length + ob.length) % 8)) % 8;
        long payload = 32L + nb.length + ob.length + pad + 4L * vols.length;
        request();
        requireV19("durable change-feed slots");
        begin(Protocol.OP_FEED_SLOT_CREATE, payload);
        out.putInt(f).putShort((short) nb.length).putShort((short) ob.length)
                .putInt(vols.length).putInt(0).putLong(spec.maxAgeS()).putLong(spec.maxBytes());
        putBytes(nb);
        if (ob.length > 0)
            putBytes(ob);
        if (pad > 0)
            putBytes(new byte[pad]);
        for (int v : vols)
            space(Integer.BYTES).putInt(v);
        send();
        int st = frame();
        List<FeedCursor> l = new ArrayList<>();
        if (st == Status.OK) {
            int p = in.position(), n = bodyLen >= 8 ? in.getInt(p) : -1;
            if (n < 0 || bodyLen != 8 + (long) n * FeedCursor.BYTES)
                throw lost(Status.ERR_CORRUPT, "FEED_SLOT_CREATE reply of " + bodyLen + " bytes");
            for (int i = 0, r = p + 8; i < n; i++, r += FeedCursor.BYTES)
                l.add(new FeedCursor(in.getLong(r), in.getLong(r + 8), in.getInt(r + 16), in.getInt(r + 20)));
        }
        endReply();
        check(st);
        return l;
    }

    /**
     * Advances durable change-feed slot {@code name} on {@code cursors} (protocol 19).
     *
     * @param name slot name
     * @param cursors per-volume cursors to advance to
     * @param flags 0 or {@link FeedSlotSpec#RESYNCED}
     * @throws TsdbException on server or protocol error
     */
    public void feedAdvance(String name, List<FeedCursor> cursors, int flags) throws TsdbException {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(cursors, "cursors");
        byte[] nb = utf8(name, "slot name");
        if (nb.length == 0 || nb.length > 128 || cursors.isEmpty())
            throw new IllegalArgumentException("invalid feedAdvance arguments");
        int pad = (8 - (nb.length % 8)) % 8;
        long payload = 16L + nb.length + pad + (long) cursors.size() * FeedCursor.BYTES;
        request();
        requireV19("durable change-feed slots");
        begin(Protocol.OP_FEED_ADVANCE, payload);
        out.putInt(flags).putShort((short) nb.length).putShort((short) 0).putInt(cursors.size()).putInt(0);
        putBytes(nb);
        if (pad > 0)
            putBytes(new byte[pad]);
        for (FeedCursor c : cursors)
            c.put(space(FeedCursor.BYTES));
        send();
        int st = frame();
        endReply();
        check(st);
    }

    /**
     * Drops durable change-feed slot {@code name} (protocol 19).
     *
     * @param name slot name
     * @throws TsdbException on server or protocol error
     */
    public void feedSlotDrop(String name) throws TsdbException {
        Objects.requireNonNull(name, "name");
        byte[] nb = utf8(name, "slot name");
        if (nb.length == 0 || nb.length > 128)
            throw new IllegalArgumentException("invalid slot name");
        request();
        requireV19("durable change-feed slots");
        begin(Protocol.OP_FEED_SLOT_DROP, 4L + nb.length);
        out.putShort((short) nb.length).putShort((short) 0);
        putBytes(nb);
        send();
        int st = frame();
        endReply();
        check(st);
    }

    /**
     * Lists durable change-feed slots visible to this caller (protocol 19).
     *
     * @return list of slots
     * @throws TsdbException on server or protocol error
     */
    public List<FeedSlotInfo> feedSlotList() throws TsdbException {
        return readWithReconnect(() -> {
            request();
            requireV19("durable change-feed slots");
            begin(Protocol.OP_FEED_SLOT_LIST, 0);
            send();
            int st = frame();
            List<FeedSlotInfo> l = new ArrayList<>();
            if (st == Status.OK) {
                int p = in.position(), end = p + bodyLen;
                if (bodyLen < 8)
                    throw lost(Status.ERR_CORRUPT, "FEED_SLOT_LIST reply of " + bodyLen + " bytes");
                int ns = in.getInt(p);
                if (ns < 0)
                    throw lost(Status.ERR_CORRUPT, "FEED_SLOT_LIST negative count " + ns);
                int at = p + 8;
                for (int i = 0; i < ns; i++) {
                    if (end - at < Protocol.FEED_SLOT_LIST_HDR)
                        throw lost(Status.ERR_CORRUPT, "FEED_SLOT_LIST truncated");
                    long slotId = in.getLong(at);
                    int state = in.getInt(at + 8), flags = in.getInt(at + 12), invReason = in.getInt(at + 16),
                            nv = in.getInt(at + 20);
                    long maxAgeS = in.getLong(at + 24), maxBytes = in.getLong(at + 32);
                    int nl = in.getShort(at + 40) & 0xffff, ol = in.getShort(at + 42) & 0xffff;
                    at += Protocol.FEED_SLOT_LIST_HDR;
                    int pad = (8 - ((nl + ol) % 8)) % 8;
                    if (nl == 0 || nl > 128 || ol > 128 || nv < 0
                            || end - at < (long) nl + ol + pad + (long) nv * Protocol.FEED_SLOT_VOL_REC)
                        throw lost(Status.ERR_CORRUPT, "FEED_SLOT_LIST entry malformed");
                    byte[] nb = new byte[nl], ob = new byte[ol];
                    in.position(at);
                    in.get(nb);
                    in.get(ob);
                    at += nl + ol + pad;
                    List<FeedSlotInfo.VolInfo> vols = new ArrayList<>(nv);
                    for (int k = 0; k < nv; k++, at += Protocol.FEED_SLOT_VOL_REC) {
                        vols.add(new FeedSlotInfo.VolInfo(in.getInt(at), in.getInt(at + 4), in.getInt(at + 8),
                                in.getInt(at + 12), in.getLong(at + 16), in.getLong(at + 24), in.getLong(at + 32),
                                in.getLong(at + 40), in.getLong(at + 48)));
                    }
                    l.add(new FeedSlotInfo(new String(nb, StandardCharsets.UTF_8),
                            new String(ob, StandardCharsets.UTF_8), slotId, state, flags, invReason, maxAgeS,
                            maxBytes, List.copyOf(vols)));
                }
                if (at != end)
                    throw lost(Status.ERR_CORRUPT, "FEED_SLOT_LIST trailing bytes");
            }
            endReply();
            check(st);
            return l;
        });
    }

    // ---------------------------------------------------- deletes and retention

    /**
     * Deletes every row of a series with {@code start <= ts < end}; {@code start >= end}
     * deletes nothing. It returns once the delete is durable and visible: queries stop seeing the rows at once,
     * merges remove them from disk later. {@link Long#MIN_VALUE} and {@link Long#MAX_VALUE} leave a side unbounded.
     * Pending inserts are collected first.
     *
     * @param series the series id
     * @param start the first timestamp deleted, ms since the epoch
     * @param end the first timestamp kept after the range
     * @throws TsdbException the first error of earlier pipelined inserts
     */
    public void deleteRange(long series, long start, long end) throws TsdbException {
        checkId(series);
        request();
        long seq = takeSeq();
        begin(Protocol.OP_DELETE_RANGE, 24 + Protocol.IDEMP_HEADER);
        out.putLong(series).putLong(start).putLong(end).putLong(seq).putInt(0).putInt(0);
        send();
        int st = frame();
        endReply();
        check(st);
    }

    /**
     * Replaces the rows of a series in {@code [start, end)} by {@code timestamps} and {@code values}, atomically:
     * a reader sees either the old rows or the new ones. Every timestamp must lie in the
     * range; no rows make it a delete. The column's type must be the series' type; its nulls are written as nulls.
     * The rows travel in one plain frame of at most 256 MiB.
     *
     * @param series the series id
     * @param start the first timestamp replaced, ms since the epoch
     * @param end the first timestamp kept after the range
     * @param timestamps ms since the epoch, each in {@code [start, end)}
     * @param values the values; as long as {@code timestamps}
     * @throws IllegalArgumentException if the lengths differ or the rows do not fit in one frame
     * @throws TsdbException with {@link Status#ERR_INVALID} for a timestamp outside the range, a column of another
     *     type than the series; the first error of earlier pipelined inserts
     */
    public void replaceRange(long series, long start, long end, long[] timestamps, Column values)
            throws TsdbException {
        replaceRangeEx(series, start, end, timestamps, values, 0);
    }

    /** Replaces {@code [start, end)} bypassing lossy rounding ({@link LossyConfig#WRITE_EXACT}). */
    public void replaceRangeExact(long series, long start, long end, long[] timestamps, Column values)
            throws TsdbException {
        replaceRangeEx(series, start, end, timestamps, values, LossyConfig.WRITE_EXACT);
    }

    /** Replaces {@code [start, end)} with explicit write flags ({@code 0} or {@link LossyConfig#WRITE_EXACT}). */
    public void replaceRangeEx(long series, long start, long end, long[] timestamps, Column values, int writeFlags)
            throws TsdbException {
        if ((writeFlags & ~LossyConfig.WRITE_EXACT) != 0)
            throw new TsdbException(Status.ERR_INVALID, "invalid write flags", null);
        int exactFlag = 0;
        if ((writeFlags & LossyConfig.WRITE_EXACT) != 0) {
            if (serverVersion < 17)
                throw new TsdbException(Status.ERR_INVALID, "TSDB_EXACT requires protocol 17", null);
            exactFlag = Protocol.EXACT;
        }
        int n = sameLength(Objects.requireNonNull(timestamps, "timestamps"), Objects.requireNonNull(values, "values"));
        ValueType type = values.type();
        byte[] valid = Values.validity(values, 0, n);
        long payload = Protocol.REPLACE_HEADER + Protocol.IDEMP_HEADER + (long) n * (Long.BYTES + type.width)
                + (valid != null ? valid.length : 0);
        if (payload > Protocol.MAX_FRAME - 5)
            throw new IllegalArgumentException(n + " rows do not fit in one request");
        checkId(series);
        request();
        long seq = takeSeq();
        begin(Protocol.OP_REPLACE_RANGE, payload);
        out.putInt(n).put((byte) type.code)
                .put((byte) (Protocol.IDEMP | exactFlag | (valid != null ? Protocol.VALID : 0))).putShort((short) 0);
        out.putLong(series);
        out.putLong(start).putLong(end).putLong(seq).putInt(0).putInt(0);
        putLongs(timestamps, 0, n);
        putColumn(values, 0, n);
        if (valid != null)
            putBytes(valid);
        send();
        int st = frame();
        endReply();
        check(st);
    }

    // --------------------------------------------------------------------- lossy (protocol 17)

    private void requireV17(String op) throws TsdbException {
        if (serverVersion < 17)
            throw new TsdbException(Status.ERR_INVALID, op + " requires protocol 17, server speaks " + serverVersion, null);
    }

    private void requireV18(String what) throws TsdbException {
        if (serverVersion < 18)
            throw new TsdbException(Status.ERR_INVALID, what + " requires protocol 18, server speaks " + serverVersion, null);
    }

    private void requireV19(String what) throws TsdbException {
        if (serverVersion < 19)
            throw new TsdbException(Status.ERR_INVALID, what + " requires protocol 19, server speaks " + serverVersion, null);
    }

    private static void validateLossy(LossyConfig cfg) throws TsdbException {
        if (cfg == null || cfg.mode() == null || cfg.exp() < Byte.MIN_VALUE || cfg.exp() > Byte.MAX_VALUE)
            throw new TsdbException(Status.ERR_INVALID, "invalid lossy config", null);
        boolean isFlt = cfg.mode() == LossyMode.DEADBAND || cfg.mode() == LossyMode.SWINGDOOR;
        if (cfg.mode() == LossyMode.BOUND && (!Double.isFinite(cfg.band()) || cfg.band() <= 0.0))
            throw new TsdbException(Status.ERR_INVALID, "invalid lossy bound band", null);
        if (isFlt) {
            if (cfg.exp() != 0 || cfg.maxGapMs() < 0L || !Double.isFinite(cfg.band()) || cfg.band() < 0.0)
                throw new TsdbException(Status.ERR_INVALID, "invalid lossy filter config", null);
            if (cfg.band() == 0.0 && Double.doubleToRawLongBits(cfg.band()) != 0L)
                throw new TsdbException(Status.ERR_INVALID, "invalid lossy filter band", null);
        } else if (cfg.maxGapMs() != 0L) {
            throw new TsdbException(Status.ERR_INVALID, "maxGapMs must be 0 for non-filter lossy modes", null);
        }
    }

    private void putLossyRec(LossyConfig cfg) {
        boolean isFlt = cfg.mode() == LossyMode.DEADBAND || cfg.mode() == LossyMode.SWINGDOOR;
        double band = (cfg.mode() == LossyMode.BOUND || isFlt) ? cfg.band() : 0.0;
        long mg = isFlt ? cfg.maxGapMs() : 0L;
        out.put((byte) cfg.mode().code).put((byte) cfg.exp()).putShort((short) 0).putInt(0)
                .putLong(cfg.fromTs()).putDouble(band).putLong(mg);
    }

    private LossyConfig readLossyRec() throws TsdbException {
        int m = Byte.toUnsignedInt(in.get());
        int exp = in.get();
        in.getShort();
        in.getInt();
        long fromTs = in.getLong();
        double band = in.getDouble();
        long maxGapMs = in.getLong();
        LossyMode mode;
        try {
            mode = LossyMode.fromCode(m);
        } catch (IllegalArgumentException e) {
            throw lost(Status.ERR_CORRUPT, "unknown lossy mode " + m);
        }
        boolean isFlt = mode == LossyMode.DEADBAND || mode == LossyMode.SWINGDOOR;
        if (mode == LossyMode.BOUND && (!Double.isFinite(band) || band <= 0.0))
            throw lost(Status.ERR_CORRUPT, "invalid lossy bound band");
        if (isFlt && (exp != 0 || maxGapMs < 0L || !Double.isFinite(band) || band < 0.0))
            throw lost(Status.ERR_CORRUPT, "invalid lossy filter params");
        if (!isFlt && maxGapMs != 0L)
            throw lost(Status.ERR_CORRUPT, "nonzero max_gap_ms for non-filter lossy mode");
        return new LossyConfig(mode, exp, band, fromTs, maxGapMs);
    }

    /** Creates a series with opt-in error-bounded lossy compression ({@code SERIES_CREATE_LOSSY}, protocol 17). */
    public long createLossySeries(String name, ValueType type, String path, int flags, LossyConfig lossy)
            throws TsdbException {
        Objects.requireNonNull(lossy, "lossy");
        return createLossySeriesHistory(name, type, path, flags, List.of(lossy));
    }

    /**
     * Creates a float series with a declared client-side deadband or swinging-door filter ({@code SERIES_CREATE_LOSSY},
     * protocol 17).
     *
     * @param name series name
     * @param type must be {@link ValueType#FLOAT32} or {@link ValueType#FLOAT64}
     * @param path volume directory on the server, or {@code null} for the default volume
     * @param flags immutable series flags bitmask (0 or {@link #SERIES_UNIQUE_TS})
     * @param filterCfg declared filter config ({@link LossyMode#DEADBAND} or {@link LossyMode#SWINGDOOR})
     * @return series id
     * @throws TsdbException on validation, server, or transport error
     */
    public long createSeriesFiltered(String name, ValueType type, String path, int flags, LossyConfig filterCfg)
            throws TsdbException {
        try {
            SeriesFilter.validateConfig(filterCfg);
        } catch (IllegalArgumentException e) {
            throw new TsdbException(Status.ERR_INVALID, e.getMessage(), e);
        }
        return createLossySeries(name, type, path, flags, filterCfg);
    }

    /**
     * Declares a client-side deadband or swinging-door filter on an existing float series ({@code SERIES_LOSSY_SET},
     * protocol 17). Returns the effective {@code from_ts}.
     *
     * @param series series id
     * @param filterCfg declared filter config ({@link LossyMode#DEADBAND} or {@link LossyMode#SWINGDOOR})
     * @return effective {@code from_ts}
     * @throws TsdbException on validation, server, or transport error
     */
    public long declareFilter(long series, LossyConfig filterCfg) throws TsdbException {
        try {
            SeriesFilter.validateConfig(filterCfg);
        } catch (IllegalArgumentException e) {
            throw new TsdbException(Status.ERR_INVALID, e.getMessage(), e);
        }
        return setLossy(series, filterCfg);
    }

    /**
     * Filters {@code (timestamps, values)} through {@code filter} and inserts any kept points into {@code series}.
     *
     * @param series series id
     * @param filter client-side filter state for {@code series}
     * @param timestamps sample timestamps in ms since the epoch
     * @param values float32 or float64 column matching {@code timestamps.length}
     * @param flush if {@code true}, flush any pending swinging-door point after the batch
     * @return number of kept points sent to the server
     * @throws TsdbException on server or transport error
     */
    public int insertSeriesFiltered(long series, SeriesFilter filter, long[] timestamps, Column values, boolean flush)
            throws TsdbException {
        Objects.requireNonNull(filter, "filter");
        SeriesFilter.State snap = filter.snapshot();
        SeriesFilter.FilteredColumn kept = filter.filterColumn(timestamps, values, flush);
        if (kept.size() > 0) {
            try {
                insertSeriesValues(series, kept.timestamps(), kept.values());
            } catch (TsdbException | RuntimeException e) {
                filter.restore(snap);
                throw e;
            }
        }
        return kept.size();
    }

    /** Creates a series atomically with a full timestamp-ordered lossy history ({@code SERIES_CREATE_LOSSY}). */
    public long createLossySeriesHistory(String name, ValueType type, String path, int flags, List<LossyConfig> history)
            throws TsdbException {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(type, "type");
        if (history == null || history.isEmpty() || history.size() > Protocol.LOSSY_HISTORY_MAX
                || flags < 0 || flags > 0xff)
            throw new TsdbException(Status.ERR_INVALID, "invalid createLossySeriesHistory arguments", null);
        for (LossyConfig h : history)
            validateLossy(h);
        byte[] nb = name.getBytes(StandardCharsets.UTF_8);
        byte[] pb = path != null ? path.getBytes(StandardCharsets.UTF_8) : new byte[0];
        if (nb.length == 0 || nb.length > 65535 || pb.length > 65535)
            throw new TsdbException(Status.ERR_INVALID, "invalid series or volume name", null);
        requireV17("createLossySeries");
        request();
        begin(Protocol.OP_SERIES_CREATE_LOSSY, 4 + nb.length + 2 + pb.length + 8 + history.size() * Protocol.LOSSY_WIRE_REC);
        out.put((byte) type.code).put((byte) flags).putShort((short) nb.length);
        putBytes(nb);
        out.putShort((short) pb.length);
        if (pb.length > 0)
            putBytes(pb);
        out.putInt(history.size()).putInt(0);
        for (LossyConfig h : history)
            putLossyRec(h);
        send();
        int st = frame();
        if (st == 0 && bodyLen != 8)
            throw lost(Status.ERR_CORRUPT, "SERIES_CREATE_LOSSY reply");
        long id = st == 0 ? in.getLong() : 0;
        endReply();
        check(st);
        return id;
    }

    /** Changes an existing float series' lossy setting ({@code SERIES_LOSSY_SET}, protocol 17). Returns effective from_ts. */
    public long setLossy(long series, LossyConfig lossy) throws TsdbException {
        checkId(series);
        validateLossy(lossy);
        requireV17("setLossy");
        request();
        begin(Protocol.OP_SERIES_LOSSY_SET, 8 + Protocol.LOSSY_WIRE_REC);
        out.putLong(series);
        putLossyRec(lossy);
        send();
        int st = frame();
        if (st == 0 && bodyLen != 8)
            throw lost(Status.ERR_CORRUPT, "SERIES_LOSSY_SET reply");
        long eff = st == 0 ? in.getLong() : 0;
        endReply();
        check(st);
        return eff;
    }

    /** Sends one {@code SERIES_LOSSY_SET_MULTI} frame ({@code <= LOSSY_MULTI_MAX}, already duplicate-checked). */
    long[] setLossyMultiFrame(long[] series, int off, int chunk, LossyConfig lossy) throws TsdbException {
        validateLossy(lossy);
        requireV17("setLossyMulti");
        boolean isFlt = lossy.mode() == LossyMode.DEADBAND || lossy.mode() == LossyMode.SWINGDOOR;
        double band = (lossy.mode() == LossyMode.BOUND || isFlt) ? lossy.band() : 0.0;
        long mg = isFlt ? lossy.maxGapMs() : 0L;
        request();
        begin(Protocol.OP_SERIES_LOSSY_SET_MULTI, 32 + chunk * 8);
        out.putInt(chunk).put((byte) lossy.mode().code).put((byte) lossy.exp()).putShort((short) 0)
                .putLong(lossy.fromTs()).putDouble(band).putLong(mg);
        for (int i = 0; i < chunk; i++)
            out.putLong(series[off + i]);
        send();
        int st = frame();
        if (st == 0 && bodyLen != chunk * 8)
            throw lost(Status.ERR_CORRUPT, "SERIES_LOSSY_SET_MULTI reply");
        long[] res = null;
        if (st == 0) {
            res = new long[chunk];
            for (int i = 0; i < chunk; i++)
                res[i] = in.getLong();
        }
        endReply();
        check(st);
        return res;
    }

    /** Changes the lossy setting of {@code series} in list order ({@code SERIES_LOSSY_SET_MULTI}, protocol 17, W14). */
    public long[] setLossyMulti(long[] series, LossyConfig lossy) throws TsdbException {
        if (series == null)
            throw new TsdbException(Status.ERR_INVALID, "invalid setLossyMulti arguments", null);
        validateLossy(lossy);
        requireV17("setLossyMulti");
        if (series.length == 0)
            return new long[0];
        for (long id : series)
            checkId(id);
        if (series.length > 1) {
            long[] sorted = Arrays.copyOf(series, series.length);
            Arrays.sort(sorted);
            for (int i = 1; i < sorted.length; i++) {
                if (sorted[i] == sorted[i - 1])
                    throw new TsdbException(Status.ERR_INVALID, "duplicate series id in setLossyMulti", null);
            }
        }
        long[] outEff = new long[series.length];
        int done = 0;
        for (int off = 0; off < series.length; off += Protocol.LOSSY_MULTI_MAX) {
            int chunk = Math.min(Protocol.LOSSY_MULTI_MAX, series.length - off);
            try {
                long[] sub = setLossyMultiFrame(series, off, chunk, lossy);
                System.arraycopy(sub, 0, outEff, off, chunk);
                done += chunk;
            } catch (TsdbException e) {
                if (done > 0 && e.status() != Status.ERR_IO && e.status() != Status.ERR_CORRUPT)
                    throw new TsdbException(Status.ERR_PARTIAL, "setLossyMulti partially applied (" + done + "/" + series.length + ")", e);
                throw e;
            }
        }
        return outEff;
    }

    /** Returns the active (newest) lossy setting of {@code series} ({@code SERIES_LOSSY_GET}, protocol 17). */
    public LossyConfig seriesLossy(long series) throws TsdbException {
        checkId(series);
        requireV17("seriesLossy");
        return readWithReconnect(() -> {
            request();
            begin(Protocol.OP_SERIES_LOSSY_GET, 8);
            out.putLong(series);
            send();
            int st = frame();
            if (st == 0 && bodyLen != Protocol.LOSSY_WIRE_REC)
                throw lost(Status.ERR_CORRUPT, "SERIES_LOSSY_GET reply");
            LossyConfig cfg = st == 0 ? readLossyRec() : null;
            endReply();
            check(st);
            return cfg;
        });
    }

    /** Returns the full timestamp-ordered lossy setting history of {@code series} ({@code SERIES_LOSSY_HISTORY}). */
    public List<LossyConfig> seriesLossyHistory(long series) throws TsdbException {
        checkId(series);
        requireV17("seriesLossyHistory");
        return readWithReconnect(() -> {
            request();
            begin(Protocol.OP_SERIES_LOSSY_HISTORY, 8);
            out.putLong(series);
            send();
            int st = frame();
            List<LossyConfig> list = null;
            if (st == 0) {
                if (bodyLen < 8)
                    throw lost(Status.ERR_CORRUPT, "SERIES_LOSSY_HISTORY reply");
                int cnt = in.getInt();
                in.getInt();
                if (cnt < 0 || cnt > Protocol.LOSSY_HISTORY_MAX || bodyLen != 8 + cnt * Protocol.LOSSY_WIRE_REC)
                    throw lost(Status.ERR_CORRUPT, "SERIES_LOSSY_HISTORY count " + cnt);
                list = new ArrayList<>(cnt);
                for (int i = 0; i < cnt; i++)
                    list.add(readLossyRec());
            }
            endReply();
            check(st);
            return list;
        });
    }

    /** Returns the conservative upper error bound for {@code series} over {@code [start, end)} ({@code SERIES_LOSSY_BOUND}). */
    public LossyBound seriesLossyBound(long series, long start, long end) throws TsdbException {
        checkId(series);
        requireV17("seriesLossyBound");
        return readWithReconnect(() -> {
            request();
            begin(Protocol.OP_SERIES_LOSSY_BOUND, 24);
            out.putLong(series).putLong(start).putLong(end);
            send();
            int st = frame();
            if (st == 0 && bodyLen != 24)
                throw lost(Status.ERR_CORRUPT, "SERIES_LOSSY_BOUND reply");
            LossyBound b = null;
            if (st == 0) {
                double ma = in.getDouble();
                double mr = in.getDouble();
                int fl = in.getInt();
                in.getInt();
                b = new LossyBound(ma, mr, fl);
            }
            endReply();
            check(st);
            return b;
        });
    }

    /** Adds a rule-based lossy default ({@code LOSSY_RULE_ADD}, protocol 17). */
    public long lossyRuleAdd(int volume, int selKind, String pattern, LossyConfig cfg, int flags)
            throws TsdbException {
        Objects.requireNonNull(cfg, "cfg");
        validateLossy(cfg);
        requireV17("lossyRuleAdd");
        byte[] pat = (pattern == null ? "" : pattern).getBytes(StandardCharsets.UTF_8);
        if (selKind < LossyRule.SEL_ALL || selKind > LossyRule.SEL_GLOB
                || (flags & ~LossyRule.FLAG_EXISTING) != 0 || pat.length >= LossyRule.PAT_MAX) {
            throw new TsdbException(Status.ERR_INVALID);
        }
        request();
        begin(Protocol.OP_LOSSY_RULE_ADD, 16 + Protocol.LOSSY_WIRE_REC + pat.length);
        out.putInt(volume).putInt(selKind).putInt(flags).putShort((short) pat.length).putShort((short) 0);
        putLossyRec(cfg);
        if (pat.length > 0)
            out.put(pat);
        send();
        int st = frame();
        if (st == 0 && bodyLen != 8)
            throw lost(Status.ERR_CORRUPT, "LOSSY_RULE_ADD reply");
        long rid = st == 0 ? in.getLong() : 0;
        endReply();
        check(st);
        return rid;
    }

    /** Drops an active lossy rule by id on {@code volume} ({@code LOSSY_RULE_DROP}, protocol 17). */
    public void lossyRuleDrop(int volume, long ruleId) throws TsdbException {
        requireV17("lossyRuleDrop");
        if (ruleId == 0 || volume < 0 || volume >= LossyRule.ALL_VOLUMES)
            throw new TsdbException(Status.ERR_INVALID);
        request();
        begin(Protocol.OP_LOSSY_RULE_DROP, 16);
        out.putInt(volume).putInt(0).putLong(ruleId);
        send();
        int st = frame();
        endReply();
        check(st);
    }

    /** Lists active lossy rules on {@code volume} (or {@link LossyRule#ALL_VOLUMES}) ({@code LOSSY_RULE_LIST}). */
    public List<LossyRule> lossyRuleList(int volume) throws TsdbException {
        requireV17("lossyRuleList");
        return readWithReconnect(() -> {
            request();
            begin(Protocol.OP_LOSSY_RULE_LIST, 8);
            out.putInt(volume).putInt(0);
            send();
            int st = frame();
            List<LossyRule> list = new ArrayList<>();
            if (st == 0) {
                if (bodyLen < 8)
                    throw lost(Status.ERR_CORRUPT, "LOSSY_RULE_LIST reply");
                int cnt = in.getInt();
                int z = in.getInt();
                if (z != 0 || cnt < 0)
                    throw lost(Status.ERR_CORRUPT, "LOSSY_RULE_LIST reply header");
                long rem = bodyLen - 8L;
                for (int i = 0; i < cnt; i++) {
                    if (rem < 64)
                        throw lost(Status.ERR_CORRUPT, "LOSSY_RULE_LIST rule header");
                    long id = in.getLong();
                    int vol = in.getInt();
                    int flags = in.getInt();
                    int selKind = in.getInt();
                    int firstId = in.getInt();
                    LossyConfig cfg = readLossyRec();
                    int pl = Short.toUnsignedInt(in.getShort());
                    int z16 = Short.toUnsignedInt(in.getShort());
                    int z32 = in.getInt();
                    int padded = (pl + 7) & ~7;
                    if (z16 != 0 || z32 != 0 || pl >= LossyRule.PAT_MAX || rem < 64L + padded)
                        throw lost(Status.ERR_CORRUPT, "LOSSY_RULE_LIST rule entry");
                    byte[] pb = new byte[padded];
                    if (padded > 0)
                        in.get(pb);
                    rem -= 64L + padded;
                    String pat = pl > 0 ? new String(pb, 0, pl, StandardCharsets.UTF_8) : "";
                    list.add(new LossyRule(id, vol, flags, selKind, firstId, cfg, pat));
                }
                if (rem != 0)
                    throw lost(Status.ERR_CORRUPT, "LOSSY_RULE_LIST trailing bytes");
            }
            endReply();
            check(st);
            return list;
        });
    }

    /** Sets or disables the age-based summary policy of {@code series} ({@code SERIES_SUMMARY_SET}, protocol 17). */
    public void seriesSetSummary(long series, SummaryPolicy policy) throws TsdbException {
        Objects.requireNonNull(policy, "policy");
        checkId(series);
        requireV17("seriesSetSummary");
        request();
        begin(Protocol.OP_SERIES_SUMMARY_SET, 24);
        out.putLong(series).putLong(policy.summarizeAfterMs()).putLong(policy.intervalMs());
        send();
        int st = frame();
        endReply();
        check(st);
    }

    /** Reads the active age-based summary policy of {@code series} ({@code SERIES_SUMMARY_GET}, protocol 17). */
    public SummaryPolicy seriesSummary(long series) throws TsdbException {
        checkId(series);
        requireV17("seriesSummary");
        return readWithReconnect(() -> {
            request();
            begin(Protocol.OP_SERIES_SUMMARY_GET, 8);
            out.putLong(series);
            send();
            int st = frame();
            SummaryPolicy pol = null;
            if (st == 0) {
                if (bodyLen != 16)
                    throw lost(Status.ERR_CORRUPT, "SERIES_SUMMARY_GET reply");
                pol = new SummaryPolicy(in.getLong(), in.getLong());
            }
            endReply();
            check(st);
            return pol;
        });
    }

    /**
     * Adds a rule-based age summarization default ({@code SUMMARY_RULE_ADD}, protocol 17).
     *
     * @param volume volume index (0 = root, or {@link SummaryRule#ALL_VOLUMES})
     * @param selKind selector kind ({@link SummaryRule#SEL_ALL} .. {@link SummaryRule#SEL_GLOB})
     * @param pattern selector pattern (null/empty for {@link SummaryRule#SEL_ALL})
     * @param policy summary policy to apply
     * @param flags 0 (future-only) or {@link SummaryRule#FLAG_EXISTING}
     * @return the new rule id when a single volume entry was returned, or {@code 0} when applied to multiple volumes
     * @throws TsdbException on server or protocol error
     */
    public long summaryRuleAdd(int volume, int selKind, String pattern, SummaryPolicy policy, int flags)
            throws TsdbException {
        Objects.requireNonNull(policy, "policy");
        requireV17("summaryRuleAdd");
        byte[] pat = (pattern == null ? "" : pattern).getBytes(StandardCharsets.UTF_8);
        if (volume < 0 || volume > SummaryRule.ALL_VOLUMES
                || selKind < SummaryRule.SEL_ALL || selKind > SummaryRule.SEL_GLOB
                || (flags & ~SummaryRule.FLAG_EXISTING) != 0 || pat.length >= SummaryRule.PAT_MAX) {
            throw new TsdbException(Status.ERR_INVALID);
        }
        request();
        begin(Protocol.OP_SUMMARY_RULE_ADD, Protocol.SUMMARY_RULE_ADD_HDR + pat.length);
        out.putInt(volume).putInt(selKind).putInt(flags).putInt(pat.length);
        out.putLong(policy.summarizeAfterMs()).putLong(policy.intervalMs());
        if (pat.length > 0)
            out.put(pat);
        send();
        int st = frame();
        long rid = 0L;
        if (st == 0) {
            if (bodyLen < 4)
                throw lost(Status.ERR_CORRUPT, "SUMMARY_RULE_ADD reply");
            int cnt = in.getInt();
            if (cnt < 0 || bodyLen != 4L + (long) cnt * Protocol.SUMMARY_RULE_REPLY_ENT)
                throw lost(Status.ERR_CORRUPT, "SUMMARY_RULE_ADD reply length");
            for (int i = 0; i < cnt; i++) {
                in.getInt(); /* vol */
                long id = in.getLong();
                if (i == 0 && cnt == 1)
                    rid = id;
            }
        }
        endReply();
        check(st);
        return rid;
    }

    /** Drops an active summary rule by id on {@code volume} ({@code SUMMARY_RULE_DROP}, protocol 17). */
    public void summaryRuleDrop(int volume, long ruleId) throws TsdbException {
        requireV17("summaryRuleDrop");
        if (ruleId == 0 || volume < 0 || volume >= SummaryRule.ALL_VOLUMES)
            throw new TsdbException(Status.ERR_INVALID);
        request();
        begin(Protocol.OP_SUMMARY_RULE_DROP, 12);
        out.putInt(volume).putLong(ruleId);
        send();
        int st = frame();
        endReply();
        check(st);
    }

    /** Lists active summary rules on {@code volume} (or {@link SummaryRule#ALL_VOLUMES}) ({@code SUMMARY_RULE_LIST}). */
    public List<SummaryRule> summaryRuleList(int volume) throws TsdbException {
        requireV17("summaryRuleList");
        if (volume < 0 || volume > SummaryRule.ALL_VOLUMES)
            throw new TsdbException(Status.ERR_INVALID);
        return readWithReconnect(() -> {
            request();
            begin(Protocol.OP_SUMMARY_RULE_LIST, 4);
            out.putInt(volume);
            send();
            int st = frame();
            List<SummaryRule> list = new ArrayList<>();
            if (st == 0) {
                if (bodyLen < 4)
                    throw lost(Status.ERR_CORRUPT, "SUMMARY_RULE_LIST reply");
                int cnt = in.getInt();
                if (cnt < 0)
                    throw lost(Status.ERR_CORRUPT, "SUMMARY_RULE_LIST reply count");
                long rem = bodyLen - 4L;
                for (int i = 0; i < cnt; i++) {
                    if (rem < Protocol.SUMMARY_RULE_WIRE_HDR)
                        throw lost(Status.ERR_CORRUPT, "SUMMARY_RULE_LIST rule header");
                    long id = in.getLong();
                    int vol = in.getInt();
                    int selKind = in.getInt();
                    int flags = in.getInt();
                    int pl = in.getInt();
                    long after = in.getLong();
                    long iv = in.getLong();
                    if (pl < 0 || pl >= SummaryRule.PAT_MAX || rem < (long) Protocol.SUMMARY_RULE_WIRE_HDR + pl)
                        throw lost(Status.ERR_CORRUPT, "SUMMARY_RULE_LIST rule entry");
                    byte[] pb = new byte[pl];
                    if (pl > 0)
                        in.get(pb);
                    rem -= (long) Protocol.SUMMARY_RULE_WIRE_HDR + pl;
                    String pat = pl > 0 ? new String(pb, StandardCharsets.UTF_8) : "";
                    list.add(new SummaryRule(id, vol, flags, selKind, new SummaryPolicy(after, iv), pat));
                }
                if (rem != 0)
                    throw lost(Status.ERR_CORRUPT, "SUMMARY_RULE_LIST trailing bytes");
            }
            endReply();
            check(st);
            return list;
        });
    }

    /**
     * Sets how long a series keeps its rows, in ms: rows older than the server's clock minus
     * {@code limitMs} disappear from queries at once and from disk as merges get to them; 0 keeps them forever.
     * Set it right after creating a series to never show older rows. The limit is durable when this returns.
     *
     * @param series the series id
     * @param limitMs the age limit in ms, 0 for none
     * @throws TsdbException with {@link Status#ERR_INVALID} for a negative limit,
     *     {@link Status#ERR_NOTFOUND} for an unknown series
     */
    public void setRetention(long series, long limitMs) throws TsdbException {
        checkId(series);
        request();
        begin(Protocol.OP_SET_RETENTION, 16);
        out.putLong(series).putLong(limitMs);
        send();
        int st = frame();
        endReply();
        check(st);
    }

    /**
     * Sets a persistent default retention limit for all existing and future series across all volumes.
     * Requires the {@link Rights#RETENTION} right on {@link Selector#all()}.
     *
     * @param limitMs the age limit in ms, {@code 0} to keep everything
     * @throws TsdbException with {@link Status#ERR_INVALID} for a negative limit or {@link Status#ERR_DENIED} if unauthorized
     */
    public void setRetentionAll(long limitMs) throws TsdbException {
        setRetentionAll(Protocol.VOL_ANY, limitMs);
    }

    /**
     * Sets a persistent default retention limit for all existing and future series in one volume (or all volumes
     * when {@code volume == 0xffff}).
     *
     * @param volume volume number, or {@code 0xffff} for all volumes
     * @param limitMs the age limit in ms, {@code 0} to keep everything
     * @throws TsdbException on server or transport error
     */
    public void setRetentionAll(int volume, long limitMs) throws TsdbException {
        if (limitMs < 0 || volume < 0 || volume > Protocol.VOL_ANY)
            throw new TsdbException(Status.ERR_INVALID, "invalid setRetentionAll arguments", null);
        request();
        begin(Protocol.OP_SET_RETENTION_ALL, 16);
        out.putLong(limitMs).putInt(volume).putInt(0);
        send();
        int st = frame();
        endReply();
        check(st);
    }

    /**
     * Sets retention on a list of specified series. Requires the {@link Rights#RETENTION} right on every listed series.
     * Validates all series IDs before applying in order (not atomic across series or chunks; idempotent to retry).
     * Against a cluster on a single connection, all IDs in one call must belong to volumes led by the connected node
     * (otherwise {@link Status#ERR_INVALID}); use {@link TsdbClusterClient#setRetentionMulti} to span multiple leaders.
     *
     * @param series the series ids
     * @param limitMs the age limit in ms, {@code 0} to keep everything
     * @throws TsdbException with {@link Status#ERR_INVALID}, {@link Status#ERR_NOTFOUND}, or {@link Status#ERR_DENIED}
     */
    public void setRetentionMulti(long[] series, long limitMs) throws TsdbException {
        if (series == null || limitMs < 0)
            throw new TsdbException(Status.ERR_INVALID, "invalid setRetentionMulti arguments", null);
        if (series.length == 0)
            return;
        for (long id : series)
            checkId(id);
        for (int off = 0; off < series.length; off += Protocol.RETENTION_MULTI_MAX) {
            int chunk = Math.min(Protocol.RETENTION_MULTI_MAX, series.length - off);
            request();
            begin(Protocol.OP_SET_RETENTION_MULTI, 16 + chunk * 8);
            out.putInt(chunk).putInt(0).putLong(limitMs);
            for (int i = 0; i < chunk; i++)
                out.putLong(series[off + i]);
            send();
            int st = frame();
            endReply();
            check(st);
        }
    }

    /**
     * Returns the retention limit of a series.
     *
     * @param series the series id
     * @return the age limit in ms, 0 for none
     * @throws TsdbException as {@link #setRetention(long, long)}
     */
    public long retention(long series) throws TsdbException {
        checkId(series);
        return readWithReconnect(() -> {
            request();
            begin(Protocol.OP_GET_RETENTION, 8);
            out.putLong(series);
            send();
            int st = frame();
            if (st == 0 && bodyLen != 8)
                throw lost(Status.ERR_CORRUPT, "GET_RETENTION reply");
            long v = st == 0 ? in.getLong() : 0;
            endReply();
            check(st);
            return v;
        });
    }

    /**
     * Sets the per-series retention limit using a {@link Duration} ({@link Duration#ZERO} disables retention).
     *
     * @param series the series id
     * @param retention the maximum age to keep
     * @throws TsdbException on failure
     */
    public void setRetention(long series, Duration retention) throws TsdbException {
        Objects.requireNonNull(retention, "retention");
        if (retention.isNegative())
            throw new IllegalArgumentException("retention must not be negative");
        long ms = retention.isZero() ? 0L : Math.max(1L, retention.toMillis());
        setRetention(series, ms);
    }

    /**
     * Returns the retention limit of a series as a {@link Duration} ({@link Duration#ZERO} means no limit).
     *
     * @param series the series id
     * @return retention duration
     * @throws TsdbException on failure
     */
    public Duration retentionDuration(long series) throws TsdbException {
        return Duration.ofMillis(retention(series));
    }

    /**
     * Deletes all points in the half-open time range {@code [start, end)} for {@code series}.
     *
     * @param series the series id
     * @param start inclusive start instant
     * @param end exclusive end instant
     * @throws TsdbException on failure
     */
    public void deleteRange(long series, Instant start, Instant end) throws TsdbException {
        Objects.requireNonNull(start, "start");
        Objects.requireNonNull(end, "end");
        deleteRange(series, start.toEpochMilli(), end.toEpochMilli());
    }

    // ------------------------------------------------------------- fluent queries

    /**
     * Starts a fluent time-weighted average (TWA) query for {@code series}.
     *
     * @param series the series id
     * @return fluent time-weighted average query builder
     */
    public Queries.TimeWeightedAverageQuery timeWeightedAverage(long series) {
        return new Queries.TimeWeightedAverageQuery(this, series);
    }

    /**
     * Starts a fluent aggregate (count/sum/min/max/average) query for {@code series}.
     *
     * @param series the series id
     * @return fluent aggregate query builder
     */
    public Queries.AggregateQuery aggregate(long series) {
        return new Queries.AggregateQuery(this, series);
    }

    /**
     * Starts a fluent spread (variance/std-dev/range) query for {@code series}.
     *
     * @param series the series id
     * @return fluent spread query builder
     */
    public Queries.SpreadQuery spread(long series) {
        return new Queries.SpreadQuery(this, series);
    }

    /**
     * Starts a fluent query for the first and last value of each bucket of {@code series} (candles, counter deltas).
     *
     * @param series the series id
     * @return fluent first/last query builder
     */
    public Queries.FirstLastQuery firstLast(long series) {
        return new Queries.FirstLastQuery(this, series);
    }

    /**
     * Starts a fluent query for {@code series} on a regular time grid.
     *
     * @param series the series id
     * @return fluent resampling query builder
     */
    public Queries.ResampleQuery resample(long series) {
        return new Queries.ResampleQuery(this, series);
    }

    /**
     * Starts a fluent LTTB downsampling query for {@code series}.
     *
     * @param series the series id
     * @return fluent downsampling query builder
     */
    public Queries.DownsampleQuery downsample(long series) {
        return new Queries.DownsampleQuery(this, series);
    }

    /**
     * Starts a fluent raw points query for {@code series}.
     *
     * @param series the series id
     * @return fluent raw points query builder
     */
    public Queries.PointsQuery points(long series) {
        return new Queries.PointsQuery(this, series);
    }

    // ------------------------------------------------------------- maintenance

    /**
     * Makes everything written so far durable, without creating parts.
     *
     * @throws TsdbException if the server fails
     */
    public void commit() throws TsdbException {
        simple(Protocol.OP_COMMIT);
    }

    /**
     * Commits, then turns the server's memtable into parts.
     *
     * @throws TsdbException if the server fails
     */
    public void flush() throws TsdbException {
        simple(Protocol.OP_FLUSH);
    }

    /**
     * Merges every partition down to one part. This can take a long time on a large database.
     *
     * @throws TsdbException if the server fails
     */
    public void optimize() throws TsdbException {
        simple(Protocol.OP_OPTIMIZE);
    }

    /**
     * Returns the storage statistics of the server's database.
     *
     * @return the statistics
     * @throws TsdbException on a connection failure
     */
    public Stats stats() throws TsdbException {
        return readWithReconnect(() -> {
            request();
            begin(Protocol.OP_STATS, 0);
            send();
            int st = frame();
            if (st == 0 && bodyLen != 64)
                throw lost(Status.ERR_CORRUPT, "STATS reply of " + bodyLen + " bytes");
            Stats s = st == 0
                    ? new Stats(in.getLong(), in.getLong(), in.getLong(), in.getLong(), in.getLong(), in.getLong(),
                            in.getLong(), in.getLong())
                    : null;
            endReply();
            check(st);
            return s;
        });
    }

    /**
     * Returns what the server did for this connection's previous query: {@code queryPoints}, {@code queryRaw},
     * {@code queryValues}, {@code queryAgg}, {@code queryGroup} or {@code queryBounds} (for a {@code queryGroup} in a
     * time zone, its last request: the buckets). Queries on other connections do not change it;
     * before the first query every field is 0.
     *
     * @return the statistics of the previous query
     * @throws TsdbException on a connection failure
     */
    public QueryStats lastQueryStats() throws TsdbException {
        request();
        begin(Protocol.OP_LAST_STATS, 0);
        send();
        int st = frame();
        if (st == 0 && bodyLen != Protocol.STATS_REPLY && bodyLen != Protocol.STATS_REPLY_V17)
            throw lost(Status.ERR_CORRUPT, "LAST_STATS reply of " + bodyLen + " bytes");
        QueryStats q = null;
        if (st == 0) {
            double elapsedS = in.getDouble();
            long rows = in.getLong(), rowsDecoded = in.getLong(), rowsFromStats = in.getLong(),
                    memtableRows = in.getLong(), bytes = in.getLong(), bytesRead = in.getLong(),
                    parts = in.getLong(), granules = in.getLong(), granulesFromStats = in.getLong(),
                    resultRows = in.getLong();
            double maxAbs = 0.0, maxRel = 0.0;
            int lossyFlags = 0;
            long rowsFromSummary = 0L, granulesFromSummary = 0L;
            if (bodyLen == Protocol.STATS_REPLY_V17) {
                maxAbs = in.getDouble();
                maxRel = in.getDouble();
                lossyFlags = in.getInt();
                in.getInt();
                rowsFromSummary = in.getLong();
                granulesFromSummary = in.getLong();
            }
            q = new QueryStats(elapsedS, rows, rowsDecoded, rowsFromStats, memtableRows, bytes, bytesRead,
                    parts, granules, granulesFromStats, resultRows, maxAbs, maxRel, lossyFlags,
                    rowsFromSummary, granulesFromSummary);
        }
        endReply();
        check(st);
        return q;
    }

    private void simple(byte op) throws TsdbException {
        request();
        begin(op, 0);
        send();
        int st = frame();
        endReply();
        check(st);
    }

    // --------------------------------------------------------------------- users

    /** The iteration count of a verifier made without one ({@link #userCreate(String, char[], boolean)}). */
    public static final int SCRAM_ITERATIONS = Scram.ITERATIONS;

    /**
     * The user this connection is logged in as, with its grants; "" with every right (a superuser) on a server
     * started with {@code --no-auth}.
     *
     * @return the user
     * @throws TsdbException on a connection failure
     */
    public User whoami() throws TsdbException {
        request();
        begin(Protocol.OP_WHOAMI, 0);
        send();
        int st = frame();
        User u = st == 0 ? readUser() : null;
        if (st == 0 && in.position() != bodyEnd)
            throw lost(Status.ERR_CORRUPT, "WHOAMI reply of " + bodyLen + " bytes");
        endReply();
        check(st);
        return u;
    }

    /**
     * The users this one may see: itself, and the users it manages (every user, for a superuser).
     *
     * @return the users
     * @throws TsdbException with {@link Status#ERR_DENIED} on a server started with {@code --no-auth} (users are
     *     managed there with the offline {@code tsdb <dir> user} verbs)
     */
    public List<User> userList() throws TsdbException {
        request();
        begin(Protocol.OP_USER_LIST, 0);
        send();
        List<User> users = new ArrayList<>();
        /* chunks of one reply: u8 last, u32 n, n users; an error status ends it */
        for (;;) {
            int st = frame();
            if (st != 0) {
                endReply();
                throw error(st);
            }
            if (bodyLen < 5)
                throw lost(Status.ERR_CORRUPT, "USER_LIST chunk of " + bodyLen + " bytes");
            int last = in.get();
            long n = in.getInt() & 0xffffffffL;
            if ((last & ~1) != 0 || n > (bodyEnd - in.position()) / 7)
                throw lost(Status.ERR_CORRUPT, "USER_LIST chunk of " + bodyLen + " bytes");
            for (long i = 0; i < n; i++)
                users.add(readUser());
            if (in.position() != bodyEnd)
                throw lost(Status.ERR_CORRUPT, "USER_LIST chunk of " + bodyLen + " bytes");
            if (last == 0) {
                in.position(bodyEnd);
                continue;
            }
            endReply();
            return users;
        }
    }

    /**
     * Creates user {@code name} with {@code password} and {@value #SCRAM_ITERATIONS} iterations of PBKDF2.
     *
     * @param name the user, as the server's USERS file allows it (a tenant's users usually start with its prefix)
     * @param password 1 to {@link ConnectOptions#PASSWORD_MAX} bytes of UTF-8 without NUL
     * @param superuser whether it gets every right
     * @throws TsdbException as {@link #userCreate(String, char[], boolean, int)}
     */
    public void userCreate(String name, char[] password, boolean superuser) throws TsdbException {
        userCreate(name, password, superuser, SCRAM_ITERATIONS);
    }

    /**
     * Creates user {@code name} with {@code password}, a superuser if {@code superuser}.
     *
     * <p>The password does not travel: the client sends its verifier (a fresh 16-byte salt, StoredKey and ServerKey)
     * computed with {@code iterations} of PBKDF2.
     *
     * @param name the user
     * @param password 1 to {@link ConnectOptions#PASSWORD_MAX} bytes of UTF-8 without NUL
     * @param superuser whether it gets every right
     * @param iterations 4096 to 100,000,000
     * @throws TsdbException with {@link Status#ERR_DENIED} unless this user is a superuser, or holds {@code admin} on
     *     a prefix that {@code name} starts with (only a superuser creates superusers), and on a {@code --no-auth}
     *     server; with {@link Status#ERR_INVALID} for a name that exists or that USERS refuses
     * @throws IllegalArgumentException for a password outside that rule or with an unpaired surrogate, or an
     *     iteration count out of range
     */
    public void userCreate(String name, char[] password, boolean superuser, int iterations) throws TsdbException {
        byte[] pw = utf8(password);
        try {
            byte[] v = Scram.verifier(pw, iterations);
            byte[] rest = new byte[1 + v.length];
            rest[0] = (byte) (superuser ? Protocol.USER_SUPERUSER : 0);
            System.arraycopy(v, 0, rest, 1, v.length);
            userCall(Protocol.OP_USER_CREATE, name, rest);
        } finally {
            Arrays.fill(pw, (byte) 0);
        }
    }

    /**
     * Sets the password of user {@code name} (its own, or one of a user it manages), as {@link #userCreate} sends it,
     * with {@value #SCRAM_ITERATIONS} iterations.
     *
     * @param name the user
     * @param password 1 to {@link ConnectOptions#PASSWORD_MAX} bytes of UTF-8 without NUL
     * @throws TsdbException as {@link #userPassword(String, char[], int)}
     */
    public void userPassword(String name, char[] password) throws TsdbException {
        userPassword(name, password, SCRAM_ITERATIONS);
    }

    /**
     * Sets the password of user {@code name} (its own, or one of a user it manages), as {@link #userCreate} sends it.
     *
     * @param name the user
     * @param password 1 to {@link ConnectOptions#PASSWORD_MAX} bytes of UTF-8 without NUL
     * @param iterations 4096 to 100,000,000
     * @throws TsdbException as {@link #userCreate(String, char[], boolean, int)}; {@link Status#ERR_DENIED} also for
     *     a user holding a grant outside this one's {@code admin} selectors
     */
    public void userPassword(String name, char[] password, int iterations) throws TsdbException {
        byte[] pw = utf8(password);
        try {
            userCall(Protocol.OP_USER_PASSWORD, name, Scram.verifier(pw, iterations));
        } finally {
            Arrays.fill(pw, (byte) 0);
        }
    }

    /**
     * Drops user {@code name}; its open connections are answered {@link Status#ERR_AUTH} and closed.
     *
     * @param name the user
     * @throws TsdbException with {@link Status#ERR_DENIED} for a user this one does not manage, and for the last
     *     superuser
     */
    public void userDrop(String name) throws TsdbException {
        userCall(Protocol.OP_USER_DROP, name, new byte[0]);
    }

    /**
     * Makes user {@code name} a superuser or takes that away (superusers only).
     *
     * @param name the user
     * @param superuser whether it is one
     * @throws TsdbException with {@link Status#ERR_DENIED} unless this user is a superuser, and for taking it from the
     *     last superuser
     */
    public void userAlter(String name, boolean superuser) throws TsdbException {
        userCall(Protocol.OP_USER_ALTER, name, new byte[] {(byte) (superuser ? Protocol.USER_SUPERUSER : 0)});
    }

    /**
     * Gives user {@code name} {@code rights} on the series {@code selector} matches. Grants only add.
     *
     * <pre>{@code
     * c.grant("acme/ingest", Selector.prefix("acme/"), Rights.INSERT);
     * c.grant("acme/dash", Selector.parse("glob:acme/site?/temp"), Rights.parse("read"));
     * }</pre>
     *
     * @param name the user
     * @param selector the series
     * @param rights what it may do there
     * @throws TsdbException with {@link Status#ERR_DENIED} unless this user is a superuser or {@code selector} lies
     *     inside its own {@code admin} selectors and it manages {@code name}; with {@link Status#ERR_INVALID} for a
     *     malformed selector (a glob over 256 bytes, a 65th glob grant)
     */
    public void grant(String name, Selector selector, Rights rights) throws TsdbException {
        userCall(Protocol.OP_GRANT, name, grantBody(selector, rights));
    }

    /**
     * Takes {@code rights} on {@code selector} from user {@code name} (the grant with exactly this selector).
     *
     * @param name the user
     * @param selector the series
     * @param rights the rights to take
     * @throws TsdbException as {@link #grant}
     */
    public void revoke(String name, Selector selector, Rights rights) throws TsdbException {
        userCall(Protocol.OP_REVOKE, name, grantBody(selector, rights));
    }

    /** The u8 kind, u8 rights, u16 len, selector of GRANT and REVOKE. */
    private static byte[] grantBody(Selector selector, Rights rights) throws TsdbException {
        Objects.requireNonNull(selector, "selector");
        Objects.requireNonNull(rights, "rights");
        if (selector.kind() == Selector.Kind.UNKNOWN)
            throw new IllegalArgumentException("a selector of kind " + selector.code() + " is unknown to this client");
        byte[] t = utf8(selector.text(), "selector");
        byte[] b = new byte[4 + t.length];
        b[0] = (byte) selector.kind().ordinal();
        b[1] = (byte) rights.bits();
        b[2] = (byte) t.length;
        b[3] = (byte) (t.length >>> 8);
        System.arraycopy(t, 0, b, 4, t.length);
        return b;
    }

    /** u16 len, {@code name} and {@code rest}, sent as one request with no reply body. */
    private void userCall(byte op, String name, byte[] rest) throws TsdbException {
        byte[] n = utf8(Objects.requireNonNull(name, "name"), "user name");
        request();
        begin(op, 2 + n.length + rest.length);
        out.putShort((short) n.length).put(n);
        putBytes(rest);
        send();
        int st = frame();
        if (st == 0 && bodyLen != 0)
            throw lost(Status.ERR_CORRUPT, "reply of " + bodyLen + " bytes to a user call");
        endReply();
        check(st);
    }

    /** One user of a reply: u16 len, name, u8 flags, u32 g, g x (u8 kind, u8 rights, u16 len, selector). */
    private User readUser() throws TsdbException {
        String name = replyString();
        if (bodyEnd - in.position() < 5)
            throw lost(Status.ERR_CORRUPT, "a user cut short");
        int flags = in.get();
        long g = in.getInt() & 0xffffffffL;
        if (g > (bodyEnd - in.position()) / 4)
            throw lost(Status.ERR_CORRUPT, g + " grants in " + (bodyEnd - in.position()) + " bytes");
        List<Grant> grants = new ArrayList<>((int) g);
        for (long i = 0; i < g; i++) {
            if (bodyEnd - in.position() < 2)
                throw lost(Status.ERR_CORRUPT, "a grant cut short");
            int kind = in.get() & 0xff, rights = in.get() & 0xff;
            String text = replyString();
            // a kind a later server added is kept as UNKNOWN: whoami and userList go on working
            grants.add(new Grant(kind == 0 ? Selector.all() : Selector.fromWire(kind, text), new Rights(rights)));
        }
        return new User(name, (flags & Protocol.USER_SUPERUSER) != 0, grants);
    }

    /** u16 len and that many bytes of UTF-8, inside the reply frame. */
    private String replyString() throws TsdbException {
        int len = bodyEnd - in.position() >= 2 ? in.getShort() & 0xffff : -1;
        if (len < 0 || bodyEnd - in.position() < len)
            throw lost(Status.ERR_CORRUPT, "a string cut short");
        byte[] b = new byte[len];
        in.get(b);
        return new String(b, StandardCharsets.UTF_8);
    }

    /** A password's UTF-8 bytes, which the caller clears; an unpaired surrogate is IllegalArgumentException. */
    private static byte[] utf8(char[] password) {
        return Scram.utf8(Objects.requireNonNull(password, "password"));
    }

    // --------------------------------------------------------------------- I/O

    private static ByteBuffer direct(int n) {
        return ByteBuffer.allocateDirect(n).order(ByteOrder.LITTLE_ENDIAN);
    }

    private void check(int status) throws TsdbException {
        if (status != 0)
            throw error(status);
    }

    /** The exception for a status: with the body the server sent for UNAVAILABLE, MOVED, PARTIAL and DROPPED. */
    private TsdbException error(int status) {
        return error(status, err);
    }

    private static TsdbException error(int status, ErrorInfo info) {
        if (info == null || info.status() != status)
            info = ErrorInfo.bare(status);
        switch (status) {
        case Status.ERR_UNAVAILABLE: return new UnavailableException(info);
        case Status.ERR_MOVED: return new MovedException(info);
        case Status.ERR_PARTIAL: return new PartialException(info);
        case Status.ERR_DROPPED: return new DroppedException(info);
        default: return new TsdbException(status);
        }
    }

    private static boolean isHa(int status) {
        return status <= Status.ERR_MOVED && status >= Status.ERR_DROPPED;
    }

    /** Statuses that mean "not applied, ask again" (and, for MOVED, elsewhere). */
    private static boolean retryable(int status) {
        return status == Status.ERR_UNAVAILABLE || status == Status.ERR_MOVED;
    }

    private static void closeQuietly(java.io.Closeable ch) {
        if (ch != null) {
            try {
                ch.close();
            } catch (IOException e) {
                /* nothing left to do with it */
            }
        }
    }

    @FunctionalInterface
    private interface ReadCall<T> {
        T call() throws TsdbException;
    }

    private <T> T readWithReconnect(ReadCall<T> fn) throws TsdbException {
        boolean canRetry = opts.reconnectOptions().isEnabled() && pending == 0 && unackedLost == 0;
        int startId = ackId;
        try {
            return fn.call();
        } catch (TsdbException e) {
            if (canRetry && e.status() == Status.ERR_IO && broken && !closed
                    && !(delivered && deliveredId == startId)) {
                reconnectInternal(true);
                return fn.call();
            }
            throw e;
        }
    }

    private void ready() throws TsdbException {
        if (closed)
            throw new IllegalStateException("client is closed");
        if (broken) {
            if (opts.reconnectOptions().isEnabled()) {
                reconnectInternal(true);
            } else {
                throw new TsdbException(Status.ERR_IO, "connection lost by an earlier error", null);
            }
        }
    }

    /** Before a request that reads its reply at once: collects pipelined acknowledgements first. */
    private void request() throws TsdbException {
        if (pending == 0 && unackedLost == 0 && pendingStatus == 0 && !broken && !closed)
            return;
        await();
    }

    /** The connection is out of step with the server (or gone): close it for good. */
    private TsdbException lost(int status, String detail) {
        return lost(status, detail, null);
    }

    private TsdbException lost(int status, String detail, Throwable cause) {
        broken = true;
        closeQuietly(ch);
        closeQuietly(selector);
        return new TsdbException(status, detail, cause);
    }

    // ------------------------------------------------------------------ statistics

    /**
     * The storage numbers of series (protocol 15), computed by the server from the granule index and the memtables.
     * Any number of ids: they go in requests of up to 65,536 (1,024 with {@code resident}), and the call asks again
     * for what the server's work budget left. A series the user may not read fails in its own entry
     * ({@link Status#ERR_DENIED}, whether or not it exists); one that does not exist, for a user who reads every
     * series, with {@link Status#ERR_NOTFOUND}.
     *
     * @param ids series ids
     * @param resident fill {@link SeriesStat#residentBytes()} (bytes of the series' granules in the page cache now)
     * @return one result per id, in order
     * @throws TsdbException the request failed; {@link Status#ERR_INVALID} also when the server speaks less than
     *     protocol 15 or runs with {@code --no-stats} (nothing was sent to the former)
     */
    public List<SeriesResult<SeriesStat>> seriesStats(long[] ids, boolean resident) throws TsdbException {
        Objects.requireNonNull(ids, "ids");
        if (ids.length == 0)
            return List.of();
        statsVersion();
        int chunk = resident ? Protocol.STATS_SERIES_RESIDENT_MAX : Protocol.STATS_SERIES_MAX_IDS;
        List<SeriesResult<SeriesStat>> res = new ArrayList<>(ids.length);
        while (res.size() < ids.length) {
            int at = res.size(), m = Math.min(chunk, ids.length - at);
            request();
            begin(Protocol.OP_STATS_SERIES, 8 + (long) m * Long.BYTES);
            out.putInt(m).putInt(resident ? Protocol.STATS_RESIDENT : 0);
            putLongs(ids, at, m);
            send();
            int st = frame();
            if (st != Status.OK) {
                endReply();
                throw error(st);
            }
            int p = in.position();
            int done = bodyLen >= 8 ? in.getInt(p) : -1;
            if (done < 1 || done > m || in.getInt(p + 4) != 0
                    || bodyLen != 8 + (long) done * SeriesStat.WIRE_LEN)
                throw lost(Status.ERR_CORRUPT, "STATS_SERIES reply: " + done + " of " + m + " records in " + bodyLen
                        + " bytes");
            for (int i = 0, q = p + 8; i < done; i++, q += SeriesStat.WIRE_LEN) {
                int rs = in.getInt(q);
                SeriesStat s = SeriesStat.of(in, q);
                if (s == null && rs == 0)
                    throw lost(Status.ERR_CORRUPT, "STATS_SERIES record out of shape");
                res.add(rs == 0 ? SeriesResult.of(s) : SeriesResult.failed(rs, null));
            }
            endReply();
        }
        return Collections.unmodifiableList(res);
    }

    /**
     * The numbers of tenants (protocol 15). A superuser, or a user with {@code read} on every series, sees every
     * tenant; a tenant admin ({@code admin} on {@code prefix:Q}) each tenant whose prefix starts with Q. The call
     * follows the server's cursor, so the answer holds every row.
     *
     * @param prefixes the tenants asked for ("" is the tenant "(none)"); null or empty: every tenant the user may see
     * @param o what to include
     * @return the tenants; a row whose tenant may not be seen has status {@link Status#ERR_DENIED}, a prefix that
     *     is not in the list {@link Status#ERR_NOTFOUND}
     * @throws TsdbException the request failed; {@link Status#ERR_INVALID} also when the server speaks less than
     *     protocol 15 or runs with {@code --no-stats} (nothing was sent to the former)
     */
    public TenantStats tenantStats(String[] prefixes, TenantOptions o) throws TsdbException {
        Objects.requireNonNull(o, "options");
        String[] pre = prefixes == null ? new String[0] : prefixes;
        if (pre.length > 65535)
            throw new IllegalArgumentException(pre.length + " prefixes (at most 65535)");
        byte[][] names = new byte[pre.length][];
        long total = 0;
        for (int i = 0; i < pre.length; i++) {
            names[i] = Objects.requireNonNull(pre[i], "prefix").getBytes(java.nio.charset.StandardCharsets.UTF_8);
            if (names[i].length > 65535)
                throw new IllegalArgumentException("a prefix of " + names[i].length + " bytes (at most 65535)");
            total += 2 + names[i].length;
        }
        statsVersion();
        int flags = (o.volumes() ? Protocol.TSTATS_VOLUMES : 0) | (o.hot() > 0 ? Protocol.TSTATS_HOT : 0)
                | (o.caller() ? Protocol.TSTATS_CALLER : 0);
        List<TenantStats.Row> rows = new ArrayList<>();
        boolean partial = false, approx = false;
        int generation = 0, cursor = 0, restarts = 0;
        long hash = 0, counted = 0, listed = 0;
        for (;;) {
            request();
            begin(Protocol.OP_STATS_TENANTS, 16 + total);
            out.putShort((short) flags).putShort((short) o.hot()).putInt(pre.length).putInt(cursor).putInt(0);
            for (byte[] nm : names) {
                if (out.remaining() < 2 + nm.length)
                    send();
                out.putShort((short) nm.length).put(nm);
            }
            send();
            int st = frame();
            if (st != Status.OK) {
                endReply();
                throw error(st);
            }
            int p = in.position();
            if (bodyLen < Protocol.TSTATS_HEADER)
                throw lost(Status.ERR_CORRUPT, "STATS_TENANTS reply of " + bodyLen + " bytes");
            int count = in.getInt(p), rflags = in.getInt(p + 4), next = in.getInt(p + 8), gen = in.getInt(p + 12);
            long h = in.getLong(p + 16);
            if (cursor != 0 && (gen != generation || h != hash)) {
                /* the tenant list changed between two replies: a cursor into the old list means nothing */
                endReply();
                if (++restarts > 3)
                    throw lost(Status.ERR_IO, "the tenant list kept changing");
                rows.clear();
                partial = false;
                approx = false;
                cursor = 0;
                continue;
            }
            partial |= (rflags & 1) != 0;
            approx |= (rflags & 2) != 0;
            generation = gen;
            hash = h;
            counted = in.getLong(p + 24);
            listed = in.getLong(p + 32);
            int q = p + Protocol.TSTATS_HEADER, end = p + bodyLen;
            for (int i = 0; i < count; i++) {
                if (end - q < Protocol.TSTATS_ROW_HEAD)
                    throw lost(Status.ERR_CORRUPT, "STATS_TENANTS row cut short");
                int rs = in.getInt(q), vol = in.getInt(q + 4), rf = in.getInt(q + 8);
                int plen = in.getShort(q + 12) & 0xffff, nhot = in.getShort(q + 14) & 0xffff;
                boolean sum = vol == Protocol.TSTATS_VOLUME_SUM;
                int padded = (plen + 7) & ~7;
                long need = (long) padded + Protocol.TSTATS_DATA_FIELDS * 8L
                        + (sum && o.caller() ? Protocol.TSTATS_CALLER_FIELDS * 8L : 0)
                        + (long) nhot * Protocol.TSTATS_HOT_REC;
                q += Protocol.TSTATS_ROW_HEAD;
                if (end - q < need || (!sum && nhot != 0))
                    throw lost(Status.ERR_CORRUPT, "STATS_TENANTS row out of shape");
                byte[] pb = new byte[plen];
                in.get(q, pb);
                q += padded;
                long[] d = new long[Protocol.TSTATS_DATA_FIELDS];
                for (int k = 0; k < d.length; k++, q += 8)
                    d[k] = in.getLong(q);
                TenantStats.Numbers n = new TenantStats.Numbers(d[0], d[1], d[2], d[3], d[4], d[5], d[6], d[7], d[8],
                        d[9], d[10], d[11], d[12], d[13], d[14], d[15], d[16], d[17]);
                TenantStats.Caller c = null;
                if (sum && o.caller()) {
                    long[] x = new long[Protocol.TSTATS_CALLER_FIELDS];
                    for (int k = 0; k < x.length; k++, q += 8)
                        x[k] = in.getLong(q);
                    c = new TenantStats.Caller(x[0], x[1], x[2], x[3], x[4], x[5], x[6], x[7], x[8], x[9], x[10], x[11],
                            x[12], x[13], x[14], x[15], x[16], x[17], x[18], x[19]);
                }
                List<TenantStats.Hot> hot = new ArrayList<>(nhot);
                for (int k = 0; k < nhot; k++, q += Protocol.TSTATS_HOT_REC) {
                    int kind = in.get(q) & 0xff;
                    if (kind < 1 || kind > 3)
                        throw lost(Status.ERR_CORRUPT, "STATS_TENANTS hot kind " + kind);
                    hot.add(new TenantStats.Hot(TenantStats.HotKind.values()[kind - 1], in.getLong(q + 8),
                            in.getLong(q + 16), in.getLong(q + 24)));
                }
                rows.add(new TenantStats.Row(rs, sum ? TenantStats.VOLUME_SUM : vol,
                        new String(pb, java.nio.charset.StandardCharsets.UTF_8), (rf & 1) != 0, n, c,
                        Collections.unmodifiableList(hot)));
            }
            if (q != end)
                throw lost(Status.ERR_CORRUPT, "STATS_TENANTS reply with " + (end - q) + " bytes left over");
            endReply();
            if (next == Protocol.TSTATS_DONE)
                break;
            if (Integer.compareUnsigned(next, cursor) <= 0 || count == 0)
                throw lost(Status.ERR_CORRUPT, "STATS_TENANTS cursor does not advance");
            cursor = next;
        }
        return new TenantStats(partial, approx, generation, hash, counted, listed,
                Collections.unmodifiableList(rows));
    }

    /** The server must speak 15: an older one does not know the ops, and nothing is sent to it. */
    private void statsVersion() throws TsdbException {
        if (serverVersion < 15)
            throw new TsdbException(Status.ERR_INVALID, "statistics need protocol 15; the server speaks "
                    + serverVersion, null);
    }

    // ------------------------------------------------------------------ latest

    /**
     * The newest row of each of many series in one request (protocol 14): the row with the greatest timestamp whose
     * value is not null, answered from a table the server keeps, so the cost does not grow with the history. A series
     * without such a row answers {@link Latest.Kind#NONE}; an id the server does not know, or a user may not read,
     * fails in its own entry ({@link Status#ERR_NOTFOUND}, {@link Status#ERR_DENIED}: a denied id looks like a
     * missing one) and does not fail the others.
     *
     * @param ids series ids, up to 1,048,576
     * @param o the bound, nulls and threads
     * @return one result per id, in order
     * @throws TsdbException the request failed; {@link Status#ERR_INVALID} also when the server speaks less than
     *     protocol 14 (nothing was sent)
     */
    public List<SeriesResult<Latest>> latest(long[] ids, LatestOptions o) throws TsdbException {
        Objects.requireNonNull(ids, "ids");
        Objects.requireNonNull(o, "options");
        int n = ids.length;
        checkLatest(n, o);
        if (n == 0)
            return List.of();
        latestVersion();
        if (!opts.reconnectOptions().isEnabled())
            return latestRequest(ids, o);
        return readWithReconnect(() -> latestRequest(ids, o));
    }

    /**
     * {@link #latest(long[], LatestOptions)} with no bound: the newest non-null row of each series.
     *
     * @param ids series ids
     * @return one result per id, in order
     * @throws TsdbException as {@link #latest(long[], LatestOptions)}
     */
    public List<SeriesResult<Latest>> latest(long... ids) throws TsdbException {
        return latest(ids, LatestOptions.defaults());
    }

    /**
     * {@link #latest(long[], LatestOptions)} by name. A name is looked up once per connection and its id kept (the
     * names not known yet are looked up together, up to 256 requests out before their replies are read); a name
     * that does not resolve fails in its own entry ({@link Status#ERR_NOTFOUND}, or {@link Status#ERR_DENIED} outside
     * the user's grants, whether or not it exists).
     *
     * @param names series names
     * @param o the bound, nulls and threads
     * @return one result per name, in order
     * @throws TsdbException as {@link #latest(long[], LatestOptions)}
     */
    public List<SeriesResult<Latest>> latestByName(String[] names, LatestOptions o) throws TsdbException {
        Objects.requireNonNull(names, "names");
        Objects.requireNonNull(o, "options");
        int n = names.length;
        checkLatest(n, o);
        if (n == 0)
            return List.of();
        latestVersion();
        long[] got = new long[n];
        int firstMiss = -1;
        for (int i = 0; i < n; i++) {
            String name = Objects.requireNonNull(names[i], "name");
            if (name.isEmpty()) {
                firstMiss = i;
                break;
            }
            Long id = latestNames.get(name);
            if (id == null) {
                firstMiss = i;
                break;
            }
            got[i] = id;
        }
        if (firstMiss < 0)
            return latestRequest(got, o);
        SeriesResult<Latest>[] res = newResults(n);
        boolean[] have = new boolean[n];
        Arrays.fill(have, 0, firstMiss, true);
        int[] misses = new int[n - firstMiss];
        int nm = 0;
        for (int i = firstMiss; i < n; i++) {
            String name = Objects.requireNonNull(names[i], "name");
            if (name.isEmpty()) {
                res[i] = SeriesResult.failed(Status.ERR_INVALID, "empty series name");
                continue;
            }
            Long id = latestNames.get(name);
            if (id != null) {
                got[i] = id;
                have[i] = true;
            } else {
                misses[nm++] = i;
            }
        }
        resolveNames(names, misses, nm, got, have, res);
        int k = 0;
        for (int i = 0; i < n; i++)
            if (have[i])
                k++;
        if (k == n)
            return latestRequest(got, o);
        if (k > 0) {
            long[] ids = new long[k];
            int[] at = new int[k];
            int j = 0;
            for (int i = 0; i < n; i++) {
                if (have[i]) {
                    ids[j] = got[i];
                    at[j++] = i;
                }
            }
            long[] ends = o.ends();
            LatestOptions q = o;
            if (ends != null) {
                long[] e = new long[k];
                for (int m = 0; m < k; m++)
                    e[m] = ends[at[m]];
                q = o.ends(e);
            }
            List<SeriesResult<Latest>> answers = latestRequest(ids, q);
            for (int m = 0; m < k; m++)
                res[at[m]] = answers.get(m);
        }
        return Collections.unmodifiableList(Arrays.asList(res));
    }

    /** Name lookups sent before their replies are read. */
    private static final int NAME_WINDOW = 256;

    /**
     * Looks up the names {@code names[misses[0 .. nm)]} the cache does not hold: the requests of a window go out
     * together and their replies are read in order, so a cold list costs a round trip per window, not per name. A
     * name the lookup refuses (not found, denied, invalid) fails in its own entry of {@code res}; UNAVAILABLE and
     * MOVED, which a lone request retries, are asked again one at a time once the window is read; any other
     * status fails the call.
     */
    private void resolveNames(String[] names, int[] misses, int nm, long[] got, boolean[] have,
            SeriesResult<Latest>[] res) throws TsdbException {
        int[] sent = new int[NAME_WINDOW];
        int[] again = new int[NAME_WINDOW];
        for (int w0 = 0; w0 < nm; w0 += NAME_WINDOW) {
            int w1 = Math.min(nm, w0 + NAME_WINDOW);
            request();
            if (outKeptLen > 0)
                spillOutKept();
            int ns = 0, na = 0;
            cur = null;
            lastOp = Protocol.OP_SERIES;
            for (int m = w0; m < w1; m++) {
                int i = misses[m];
                byte[] nb;
                try {
                    nb = seriesNameBytes(names[i]);
                } catch (TsdbException e) {
                    res[i] = SeriesResult.failed(e.status(), e.getMessage());
                    continue;
                } catch (IllegalArgumentException e) { /* over-long: INVALID in its own entry, as C and Rust do */
                    res[i] = SeriesResult.failed(Status.ERR_INVALID, e.getMessage());
                    continue;
                }
                /* Coalesce the window's SERIES frames in `out` (one socket write per window, no per-name Kept:
                 * UNAVAILABLE/MOVED replies are retried individually below via seriesRequest). */
                int frameLen = 12 + nb.length;
                if (out.remaining() < frameLen)
                    send();
                out.putInt(5 + 3 + nb.length).putInt(nextId++).put(Protocol.OP_SERIES);
                out.put((byte) 0).putShort((short) nb.length).put(nb);
                sent[ns++] = i;
            }
            if (out.position() > 0)
                send();
            TsdbException first = null;
            for (int x = 0; x < ns; x++) {
                int i = sent[x];
                try {
                    long id = seriesRecv();
                    got[i] = id;
                    have[i] = true;
                    if (latestNames.size() < Protocol.LATEST_MAX_IDS)
                        latestNames.put(names[i], id);
                } catch (TsdbException e) {
                    int st = e.status();
                    if (broken)
                        throw e;
                    if (st == Status.ERR_NOTFOUND || st == Status.ERR_DENIED || st == Status.ERR_INVALID)
                        res[i] = SeriesResult.failed(st, e.getMessage());
                    else if (st == Status.ERR_UNAVAILABLE || st == Status.ERR_MOVED)
                        again[na++] = i;
                    else if (first == null)
                        first = e;
                }
            }
            if (first != null)
                throw first;
            for (int x = 0; x < na; x++) {
                int i = again[x];
                try {
                    long id = seriesRequest(names[i], false, null);
                    got[i] = id;
                    have[i] = true;
                    if (latestNames.size() < Protocol.LATEST_MAX_IDS)
                        latestNames.put(names[i], id);
                } catch (TsdbException e) {
                    int st = e.status();
                    if (st != Status.ERR_NOTFOUND && st != Status.ERR_DENIED && st != Status.ERR_INVALID)
                        throw e;
                    res[i] = SeriesResult.failed(st, e.getMessage());
                }
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static SeriesResult<Latest>[] newResults(int n) {
        return (SeriesResult<Latest>[]) new SeriesResult<?>[n];
    }

    private static void checkLatest(int n, LatestOptions o) {
        if (n > Protocol.LATEST_MAX_IDS)
            throw new IllegalArgumentException(n + " series (at most " + Protocol.LATEST_MAX_IDS + ")");
        if (o.ends() != null && o.ends().length != n)
            throw new IllegalArgumentException(o.ends().length + " ends for " + n + " series");
    }

    /** The server must speak 14: an older one does not know the op, and nothing is sent to it. */
    private void latestVersion() throws TsdbException {
        if (serverVersion < 14)
            throw new TsdbException(Status.ERR_INVALID, "QUERY_LATEST needs protocol 14; the server speaks "
                    + serverVersion, null);
    }

    private List<SeriesResult<Latest>> latestRequest(long[] ids, LatestOptions o) throws TsdbException {
        int n = ids.length;
        long[] ends = o.ends();
        int flags = (o.withNulls() ? Protocol.LATEST_WITH_NULLS : 0) | (ends != null ? Protocol.LATEST_PER_END : 0);
        request();
        begin(Protocol.OP_QUERY_LATEST,
                Protocol.LATEST_HEADER + (ends != null ? (long) n * Long.BYTES : 0) + (long) n * Long.BYTES);
        out.put((byte) flags).put((byte) 0).putShort((short) o.threads()).putInt(n)
                .putLong(ends != null ? 0 : o.end());
        if (ends != null)
            putLongs(ends, 0, n);
        putLongs(ids, 0, n);
        send();
        if (n == 1) {
            int st = frame();
            int p = in.position(), blen = bodyLen;
            if (blen < Protocol.LATEST_PREFIX)
                throw lost(Status.ERR_CORRUPT, "QUERY_LATEST reply frame of " + blen + " bytes");
            int first = in.getInt(p), m = in.getInt(p + 4);
            int tail = in.getInt(p + 8);
            if ((tail & ~1) != 0)
                throw lost(Status.ERR_CORRUPT, "QUERY_LATEST frame with a reserved byte set");
            int last = tail & 1;
            if (st != Status.OK) {
                if (m != 0 || last != 1)
                    throw lost(Status.ERR_CORRUPT, "QUERY_LATEST error frame with records");
                endReply();
                throw error(st);
            }
            if (first != 0 || m != 1 || last != 1 || blen != Protocol.LATEST_PREFIX + Protocol.LATEST_REC)
                throw lost(Status.ERR_CORRUPT, "QUERY_LATEST frame: first " + Integer.toUnsignedString(first) + ", "
                        + Integer.toUnsignedString(m) + " records, last " + last);
            int q = p + Protocol.LATEST_PREFIX;
            int rs = in.getInt(q), meta = in.getInt(q + 4);
            int kind = meta & 0xff, ty = (meta >>> 8) & 0xff;
            long ts = in.getLong(q + 8), bits = in.getLong(q + 16);
            Latest l = (meta >>> 16) == 0 ? Latest.of(kind, ty, ts, bits) : null;
            if (l == null || (rs != 0 && kind != 2) || (kind == 1 && !o.withNulls()))
                throw lost(Status.ERR_CORRUPT, "QUERY_LATEST record out of shape");
            endReply();
            return List.of(rs == 0 ? SeriesResult.of(l) : SeriesResult.failed(rs, null));
        }
        SeriesResult<Latest>[] res = newResults(n);
        int got = 0;
        for (;;) {
            int st = frame();
            int p = in.position(), blen = bodyLen;
            if (blen < Protocol.LATEST_PREFIX)
                throw lost(Status.ERR_CORRUPT, "QUERY_LATEST reply frame of " + blen + " bytes");
            int first = in.getInt(p), m = in.getInt(p + 4);
            int tail = in.getInt(p + 8);
            if ((tail & ~1) != 0)
                throw lost(Status.ERR_CORRUPT, "QUERY_LATEST frame with a reserved byte set");
            int last = tail & 1;
            if (st != Status.OK) {
                /* the request's own status: an empty closing frame (an HA status's body went to err) */
                if (m != 0 || last != 1)
                    throw lost(Status.ERR_CORRUPT, "QUERY_LATEST error frame with records");
                endReply();
                throw error(st);
            }
            if (first != got || m < 0 || m > Protocol.LATEST_FRAME_IDS || m > n - got
                    || blen != Protocol.LATEST_PREFIX + (long) m * Protocol.LATEST_REC
                    || (last == 1) != (got + m == n) || (last == 0 && m == 0))
                throw lost(Status.ERR_CORRUPT, "QUERY_LATEST frame: first " + Integer.toUnsignedString(first) + ", "
                        + Integer.toUnsignedString(m) + " records, last " + last);
            int q = p + Protocol.LATEST_PREFIX;
            for (int i = 0; i < m; i++, q += Protocol.LATEST_REC) {
                int rs = in.getInt(q), meta = in.getInt(q + 4);
                int kind = meta & 0xff, ty = (meta >>> 8) & 0xff;
                long ts = in.getLong(q + 8), bits = in.getLong(q + 16);
                Latest l = (meta >>> 16) == 0 ? Latest.of(kind, ty, ts, bits) : null;
                if (l == null || (rs != 0 && kind != 2) || (kind == 1 && !o.withNulls()))
                    throw lost(Status.ERR_CORRUPT, "QUERY_LATEST record out of shape");
                res[got++] = rs == 0 ? SeriesResult.of(l) : SeriesResult.failed(rs, null);
            }
            if (last == 1) {
                endReply();
                break;
            }
            in.position(bodyEnd); /* the reply goes on: the same id until the last frame */
        }
        return new ArrayListView<>(res);
    }

    /** Starts a request frame in the (empty) send buffer. */
    private void begin(byte op, long payload) {
        if (payload > Protocol.MAX_FRAME - 5)
            throw new IllegalArgumentException("request of " + payload + " bytes exceeds the frame limit");
        lastOp = op;
        if (outKeptLen > 0)
            spillOutKept();
        if (retryNanos > 0 && retained(op)) {
            if (!kept.isEmpty())
                trim();
            long total = payload + 9;
            if (kept.isEmpty() && total <= out.capacity()) {
                outKeptId = nextId;
                outKeptOp = op;
                outKeptLen = (int) total;
                cur = null;
            } else {
                int frameSize = (int) Math.min(total, (long) Protocol.MAX_FRAME + 4);
                cur = acquireKept(nextId, op, frameSize);
                kept.add(cur);
            }
        } else {
            cur = null;
        }
        out.putInt((int) (5 + payload)).putInt(nextId++).put(op);
    }

    private Kept acquireKept(int id, byte op, int frameSize) {
        Kept k = keptPool.pollFirst();
        if (k != null) {
            keptPoolBytes -= k.buf.length;
            k.reset(id, op, frameSize);
            return k;
        }
        return new Kept(id, op, new byte[allocKeptCap(frameSize)]);
    }

    private void releaseKept(Kept k) {
        if (k.buf.length <= KEPT_POOL_MAX_BYTES && keptPool.size() < KEPT_POOL_MAX
                && keptPoolBytes + k.buf.length <= KEPT_POOL_MAX_BYTES) {
            k.len = 0;
            keptPool.addFirst(k);
            keptPoolBytes += k.buf.length;
        }
    }

    /** Moves an unacknowledged single-flight frame out of `out` into `kept` before `out` is overwritten. */
    private void spillOutKept() {
        if (outKeptLen <= 0)
            return;
        if (outKeptId - ackId >= 0 || (refused && refusedId == outKeptId)) {
            Kept k = acquireKept(outKeptId, outKeptOp, outKeptLen);
            out.get(0, k.buf, 0, outKeptLen);
            k.len = outKeptLen;
            kept.add(k);
            keptBytes += outKeptLen;
        }
        outKeptLen = 0;
    }

    /** Requests that are sent again after a refusal: not the handshake, the login, QUERY_MULTI and the change feed
     * (their replies are delivered as they come) or CANCEL. */
    private static boolean retained(byte op) {
        return op != Protocol.OP_HELLO && op != Protocol.OP_AUTH_START && op != Protocol.OP_AUTH_CONTINUE
                && op != Protocol.OP_QUERY_MULTI && op != Protocol.OP_CANCEL && op != Protocol.OP_FEED_SUBSCRIBE;
    }

    /** Drops the kept frames of requests whose reply has been read. */
    private void trim() {
        if (outKeptLen > 0 && outKeptId - ackId < 0 && !(refused && refusedId == outKeptId))
            outKeptLen = 0;
        for (Kept k; (k = kept.peekFirst()) != null;) {
            /* a refused insert stays, with everything after it, until drain() has sent it again */
            if (k.id - ackId >= 0 || (refused && refusedId == k.id))
                break;
            kept.removeFirst();
            keptBytes -= k.len;
            releaseKept(k);
        }
        if (kept.isEmpty())
            keptBytes = 0;
    }

    private boolean hasKept(int id) {
        return (outKeptLen > 0 && outKeptId == id) || findKept(id) != null;
    }

    private Kept findKept(int id) {
        for (Kept k : kept) {
            if (k.id == id)
                return k;
        }
        return null;
    }

    /**
     * Waits until the (non-blocking) socket is ready for {@code op}, for at most the request timeout.
     *
     * @throws SocketTimeoutException if it is not
     */
    private void awaitSocket(int op) throws IOException {
        long deadline = timeoutNanos > 0 ? System.nanoTime() + timeoutNanos : 0;
        if (keyOps != op) {
            key.interestOps(op);
            keyOps = op;
        }
        while (true) {
            int n;
            if (timeoutNanos > 0) {
                long left = deadline - System.nanoTime();
                if (left <= 0)
                    throw new SocketTimeoutException("no progress for " + Duration.ofNanos(timeoutNanos));
                /* rounded up: select(ms) with 0 would wait forever */
                n = selector.select(NOOP_KEY, Math.max(1, (left + 999_999) / 1_000_000));
            } else {
                n = selector.select(NOOP_KEY);
            }
            if (n > 0)
                return;
            if (Thread.currentThread().isInterrupted())
                throw new java.nio.channels.ClosedByInterruptException();
        }
    }

    /** Writes the send buffer out, completely. */
    private void send() throws TsdbException {
        out.flip();
        if (cur != null) {
            cur.append(out);
            keptBytes += out.remaining();
        }
        try {
            if (tls != null) {
                bytesSent += tls.writeAll(ch, out, tlsWaiter);
            } else if (blocking) {
                while (out.hasRemaining())
                    bytesSent += ch.write(out);
            } else {
                while (out.hasRemaining()) {
                    int w = ch.write(out);
                    bytesSent += w;
                    if (w == 0)
                        awaitSocket(SelectionKey.OP_WRITE);
                }
            }
        } catch (IOException e) {
            throw lost(Status.ERR_IO, e instanceof SocketTimeoutException ? "timed out sending to the server"
                    : "send failed", e);
        } finally {
            out.clear();
        }
    }

    private void putLongs(long[] a, int off, int n) throws TsdbException {
        while (n > 0) {
            if (out.remaining() < Long.BYTES)
                send();
            int k = Math.min(n, out.remaining() / Long.BYTES);
            if (k <= SMALL_BULK) {
                putLongsSmall(out, a, off, k);
            } else {
                out.asLongBuffer().put(a, off, k);
                out.position(out.position() + k * Long.BYTES);
            }
            off += k;
            n -= k;
        }
    }

    private static void putLongsSmall(ByteBuffer b, long[] a, int off, int k) {
        int p = b.position();
        for (int i = 0; i < k; i++, p += Long.BYTES)
            b.putLong(p, a[off + i]);
        b.position(p);
    }

    /** The marker of a request with a series per row; a series never has this id. */
    private static void checkId(long id) {
        if (id == Protocol.MANY_SERIES)
            throw new IllegalArgumentException("series id 0xffffffffffffffff is reserved");
    }

    /**
     * Checks the ids of a request: {@code many[off .. off + n)}, or {@code one} when there is no array. Returns the
     * id field of the frame header (the many-series marker for an array).
     */
    private static long checkIds(long one, long[] many, int off, int n) {
        if (many == null) {
            checkId(one);
            return one;
        }
        Objects.checkFromIndexSize(off, n, many.length);
        for (int i = off; i < off + n; i++)
            checkId(many[i]);
        return Protocol.MANY_SERIES;
    }

    /** Zero bytes: the padding that brings an id array to a multiple of 8. */
    private void putZeros(int n) throws TsdbException {
        if (n > 0)
            putBytes(ZEROS, n);
    }

    private void putInts(int[] a, int off, int n) throws TsdbException {
        while (n > 0) {
            if (out.remaining() < Integer.BYTES)
                send();
            int k = Math.min(n, out.remaining() / Integer.BYTES);
            out.asIntBuffer().put(a, off, k);
            out.position(out.position() + k * Integer.BYTES);
            off += k;
            n -= k;
        }
    }

    private void putValues(float[] a, int off, int n) throws TsdbException {
        while (n > 0) {
            if (out.remaining() < Values.BYTES)
                send();
            int k = Math.min(n, out.remaining() / Values.BYTES);
            Values.put(out, a, off, k);
            off += k;
            n -= k;
        }
    }

    private void putColumn(Column c, int off, int n) throws TsdbException {
        int w = c.type().width;
        while (n > 0) {
            if (out.remaining() < w)
                send();
            int k = Math.min(n, out.remaining() / w);
            Values.put(out, c, off, k);
            off += k;
            n -= k;
        }
    }

    private void putBytes(byte[] a) throws TsdbException {
        putBytes(a, a.length);
    }

    private void putBytes(byte[] a, int len) throws TsdbException {
        for (int off = 0; off < len;) {
            if (!out.hasRemaining())
                send();
            int k = Math.min(len - off, out.remaining());
            out.put(a, off, k);
            off += k;
        }
    }

    private static void getLongs(ByteBuffer b, long[] a, int off, int n) {
        if (n <= SMALL_BULK) {
            getLongsSmall(b, a, off, n);
            return;
        }
        b.asLongBuffer().get(a, off, n);
        b.position(b.position() + n * Long.BYTES);
    }

    private static void getLongsSmall(ByteBuffer b, long[] a, int off, int n) {
        int p = b.position();
        for (int i = 0; i < n; i++, p += Long.BYTES)
            a[off + i] = b.getLong(p);
        b.position(p);
    }

    /** Makes at least {@code n} received bytes available in {@code in}, growing it for large frames. */
    private void fill(int n) throws TsdbException {
        if (in.remaining() >= n)
            return;
        int start;
        if (in.capacity() < n) {
            ByteBuffer b = direct(Math.max(n, Math.min(in.capacity() * 2, Protocol.MAX_FRAME)));
            b.put(in);
            in = b;
            start = 0;
        } else if (!in.hasRemaining()) {
            in.clear();
            start = 0;
        } else if (in.capacity() - in.position() >= n) {
            /* append directly after unread bytes without memmove compaction */
            start = in.position();
            in.position(in.limit());
            in.limit(in.capacity());
        } else {
            in.compact();
            start = 0;
        }
        int needEnd = start + n;
        while (in.position() < needEnd) {
            int r;
            try {
                if (tls != null) {
                    r = tls.read(ch, in, tlsWaiter);
                } else if (blocking) {
                    r = ch.read(in);
                } else {
                    r = ch.read(in);
                    if (r == 0)
                        awaitSocket(SelectionKey.OP_READ);
                }
            } catch (IOException e) {
                throw lost(Status.ERR_IO, e instanceof SocketTimeoutException ? "timed out waiting for the server"
                        : "receive failed", e);
            }
            if (r < 0)
                throw lost(Status.ERR_IO, "connection closed by the server");
        }
        in.limit(in.position());
        in.position(start);
    }

    /**
     * Reads the header of the next reply frame, which must answer request {@code ackId}, and makes its whole body
     * available in {@code in}.
     *
     * @return the status
     */
    private int frame() throws TsdbException {
        return frame(Protocol.MAX_FRAME);
    }

    /** Reads the header of the next reply frame, of at most {@code max} bytes (a QUERY_MULTI frame: 4 more). */
    private int frame(int max) throws TsdbException {
        Retry r = null;
        for (;;) {
            int st = frameRaw(max);
            /* a request the server refused before doing anything is sent again, after what the reply says, while
             * it is the only one in flight and no frame of its reply has been handed on */
            if (!retryable(st) || retryNanos <= 0 || nextId - ackId != 1 || (delivered && deliveredId == ackId)) {
                delivered = true;
                deliveredId = ackId;
                return st;
            }
            boolean inOut = outKeptLen > 0 && outKeptId == ackId;
            Kept k = inOut ? null : findKept(ackId);
            if (r == null)
                r = new Retry();
            if ((!inOut && k == null) || !retryStep(err, r)) {
                delivered = true;
                deliveredId = ackId;
                return st;
            }
            /* a MOVED went to another connection, whose buffer is empty; an UNAVAILABLE's body is still here */
            if (st == Status.ERR_UNAVAILABLE)
                in.position(bodyEnd);
            if (inOut)
                resendOutKept();
            else
                resend(k);
        }
    }

    /** Reads the header of the next reply frame of at most {@code max} bytes; no retry. */
    private int frameRaw(int max) throws TsdbException {
        fill(Protocol.REPLY_HEADER);
        int p = in.position();
        int len = in.getInt(p), id = in.getInt(p + 4);
        byte op = in.get(p + 8);
        int status = in.getInt(p + 9);
        in.position(p + Protocol.REPLY_HEADER);
        if (len < 9 || len > max || op != Protocol.OP_REPLY)
            throw lost(Status.ERR_CORRUPT, "malformed reply frame");
        if (id != ackId)
            throw lost(Status.ERR_CORRUPT, "reply to request " + Integer.toUnsignedString(id) + ", expected "
                    + Integer.toUnsignedString(ackId));
        bodyLen = len - 9;
        fill(bodyLen);
        bodyEnd = in.position() + bodyLen;
        if (isHa(status)) {
            /* the body after the op's own error reply goes to err and is cut from the reply: a streamed op's reader
             * sees the empty chunk it expects */
            byte rop;
            if (outKeptLen > 0 && outKeptId == id) {
                rop = outKeptOp;
            } else {
                Kept k = findKept(id);
                rop = k != null ? k.op : lastOp;
            }
            err = ErrorInfo.of(status, in.slice(in.position(), bodyLen), rop);
            int shape = ErrorInfo.shape(rop);
            if (shape > 0 && bodyLen >= shape
                    && (rop != Protocol.OP_QUERY_MULTI || in.getInt(in.position()) == Protocol.MULTI_END))
                bodyLen = shape;
        }
        return status;
    }

    /** What one request's retries have used so far. */
    private static final class Retry {
        long deadline;
        boolean started;
        int movedTries;
    }

    /**
     * One step of retrying a request whose reply was UNAVAILABLE or MOVED ({@code e} describes it): waits what the
     * reply asks for and follows a MOVED. True: send the request again; false: give up, the status stands (the
     * budget would be over, or a MOVED with nowhere to go).
     */
    private boolean retryStep(ErrorInfo e, Retry r) {
        if (retryNanos <= 0 || e.lost()) /* LOST: the data will not come back (design-cluster-data.md E15) */
            return false;
        long now = System.nanoTime();
        if (!r.started) {
            r.deadline = now + retryNanos;
            r.started = true;
        }
        boolean moved = e.status() == Status.ERR_MOVED;
        long delay;
        if (moved)
            delay = !e.moved().isEmpty() && (e.moved().get(0).flags() & ErrorInfo.MOVED_HANDOFF) != 0 ? 200 : 0;
        else if (!e.hasBody() || e.unavailable().isEmpty())
            delay = 1000; /* a server without the body (protocol 12) */
        else
            delay = Math.max(1, Math.min(60_000, e.retryAfterMs()));
        if (moved && r.movedTries > 0)
            delay = Math.max(delay, Math.min(50L * r.movedTries, 1000)); /* a MOVED that keeps coming: not a tight loop */
        if (r.deadline - now < delay * 1_000_000L)
            return false;
        try {
            if (delay > 0)
                Thread.sleep(delay);
        } catch (InterruptedException x) {
            Thread.currentThread().interrupt();
            return false;
        }
        if (moved) {
            r.movedTries++;
            return followMoved(e, r.deadline);
        }
        return true;
    }

    /** After MOVED: to the address it names, else to another node of the connect string. */
    private boolean followMoved(ErrorInfo e, long deadline) {
        for (ErrorInfo.Moved m : e.moved()) {
            String a = m.addr().isEmpty() ? null : ErrorInfo.parseNode(m.addr());
            if (a != null && reconnectTo(a, deadline))
                return true;
        }
        for (int k = 1; k < nodes.size(); k++) {
            int i = (nodeAt + k) % nodes.size();
            if (reconnectTo(nodes.get(i), deadline)) {
                nodeAt = i;
                return true;
            }
        }
        return false;
    }

    /**
     * Moves the connection to {@code hostPort}: connects, says HELLO and logs in there (with its own request ids; the
     * kept frames stay kept, the caller sends them again). On failure the old connection is as it was. The connect and
     * the handshake take at most the time left until {@code deadline} (System.nanoTime, the retry budget), so
     * following a MOVED cannot spend a connect timeout per node past it.
     */
    private boolean reconnectTo(String hostPort, long deadline) {
        long leftMs = (deadline - System.nanoTime()) / 1_000_000L;
        if (leftMs <= 0)
            return false;
        int colon = hostPort.lastIndexOf(':');
        String host = hostPort.substring(0, colon);
        if (host.startsWith("["))
            host = host.substring(1, host.length() - 1);
        byte[] pw = null;
        TsdbClient t;
        try {
            pw = opts.user() != null ? opts.passwordBytes() : null;
            Duration handshake = opts.connectTimeout().isZero() ? opts.requestTimeout() : opts.connectTimeout();
            Duration cap = Duration.ofMillis(leftMs);
            if (handshake.isZero() || handshake.compareTo(cap) > 0)
                handshake = cap;
            int connectMs = millis(opts.connectTimeout());
            if (connectMs == 0 || connectMs > leftMs)
                connectMs = (int) Math.min(leftMs, Integer.MAX_VALUE);
            t = connectEach(host, Integer.parseInt(hostPort.substring(colon + 1)), connectMs, handshake, opts, pw,
                    session);
        } catch (IOException | RuntimeException x) {
            return false;
        } finally {
            if (pw != null)
                Arrays.fill(pw, (byte) 0);
        }
        SocketChannel oldCh = ch;
        java.nio.channels.Selector oldSel = selector;
        ch = t.ch;
        selector = t.selector;
        key = t.key;
        blocking = t.blocking;
        keyOps = t.keyOps;
        tls = t.tls;
        targetHost = t.targetHost;
        targetPort = t.targetPort;
        t.closed = true; /* its channel is ours now */
        if (in.capacity() > IN_KEEP)
            in = inBase;
        in.clear().flip();
        serverVersion = t.serverVersion;
        loginRequired = t.loginRequired;
        scram = t.scram;
        scramPlus = t.scramPlus;
        setRequestTimeout(Duration.ofNanos(timeoutNanos));
        closeQuietly(oldCh);
        closeQuietly(oldSel);
        return true;
    }

    private static int attemptOffset(byte op, byte flags, int frameLen) {
        if (op == Protocol.OP_INSERT_VALUES
                && frameLen >= Protocol.HEADER + Protocol.VALUES_HEADER + Protocol.IDEMP_HEADER
                && (flags & Protocol.IDEMP) != 0)
            return Protocol.HEADER + Protocol.VALUES_HEADER + 8;
        if (op == Protocol.OP_REPLACE_RANGE
                && frameLen >= Protocol.HEADER + Protocol.REPLACE_HEADER + Protocol.IDEMP_HEADER
                && (flags & Protocol.IDEMP) != 0)
            return Protocol.HEADER + Protocol.REPLACE_HEADER + 8;
        if (op == Protocol.OP_DELETE_RANGE && frameLen == Protocol.HEADER + 24 + Protocol.IDEMP_HEADER)
            return Protocol.HEADER + 24 + 8;
        return -1;
    }

    /** Sends the single-flight frame kept in-place in {@code out[0..outKeptLen)} again (same id). */
    private void resendOutKept() throws TsdbException {
        int off = attemptOffset(outKeptOp, outKeptLen > 14 ? out.get(14) : 0, outKeptLen);
        if (off >= 0) {
            int curAttempt = out.getInt(off);
            if (curAttempt != Integer.MAX_VALUE)
                out.putInt(off, curAttempt + 1);
        }
        out.position(0).limit(outKeptLen);
        try {
            if (tls != null) {
                bytesSent += tls.writeAll(ch, out, tlsWaiter);
            } else if (blocking) {
                while (out.hasRemaining())
                    bytesSent += ch.write(out);
            } else {
                while (out.hasRemaining()) {
                    int w = ch.write(out);
                    bytesSent += w;
                    if (w == 0)
                        awaitSocket(SelectionKey.OP_WRITE);
                }
            }
        } catch (IOException e) {
            throw lost(Status.ERR_IO, e instanceof SocketTimeoutException ? "timed out sending to the server"
                    : "send failed", e);
        } finally {
            out.clear();
        }
    }

    /** Sends a kept frame again (same id). */
    private void resend(Kept k) throws TsdbException {
        int off = attemptOffset(k.op, k.len > 14 ? k.buf[14] : 0, k.len);
        if (off >= 0) {
            int curAttempt = (k.buf[off] & 0xff) | ((k.buf[off + 1] & 0xff) << 8)
                    | ((k.buf[off + 2] & 0xff) << 16) | ((k.buf[off + 3] & 0xff) << 24);
            if (curAttempt != Integer.MAX_VALUE) {
                int next = curAttempt + 1;
                k.buf[off] = (byte) next;
                k.buf[off + 1] = (byte) (next >>> 8);
                k.buf[off + 2] = (byte) (next >>> 16);
                k.buf[off + 3] = (byte) (next >>> 24);
            }
        }
        Kept saved = cur;
        cur = null; /* it is kept already */
        try {
            putBytes(k.buf, k.len);
            send();
        } finally {
            cur = saved;
        }
    }

    /** Current receive buffer capacity (for tests). */
    int inCapacity() {
        return in.capacity();
    }

    /** Finishes the last reply frame of a request. */
    private void endReply() {
        in.position(bodyEnd);
        ackId++;
        if (in.capacity() > IN_KEEP && !in.hasRemaining()) {
            inBase.clear().flip();
            in = inBase; /* release an oversized reply buffer without allocating a new base buffer */
        }
    }

    /**
     * The UTF-8 bytes of a name, path or zone. getBytes would turn an unpaired surrogate into '?' and so map
     * different malformed names onto one series; such names, and names with NUL (which the server refuses too), fail
     * here with ERR_INVALID before anything is sent. One pass over the string, once per request.
     */
    private static byte[] utf8(String s, String what) throws TsdbException {
        int n = s.length();
        if (n == 0)
            return EMPTY_BYTES;
        for (int i = 0; i < n; i++) {
            char ch = s.charAt(i);
            if (ch == 0)
                throw new TsdbException(Status.ERR_INVALID, what + " contains NUL", null);
            if (Character.isSurrogate(ch)) {
                if (Character.isHighSurrogate(ch) && i + 1 < n && Character.isLowSurrogate(s.charAt(i + 1))) {
                    i++;
                    continue;
                }
                throw new TsdbException(Status.ERR_INVALID, what + " contains an unpaired UTF-16 surrogate at index "
                        + i, null);
            }
        }
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        if (b.length > MAX_STRING)
            throw new IllegalArgumentException(what + " longer than 65535 bytes of UTF-8");
        return b;
    }

    private static int sameLength(long[] ts, float[] values) {
        if (ts.length != values.length)
            throw new IllegalArgumentException("timestamps and values differ in length");
        return ts.length;
    }

    private static int sameLength(long[] ts, Column values) {
        if (ts.length != values.size())
            throw new IllegalArgumentException("timestamps and values differ in length");
        return ts.length;
    }

    private static int sameLength(long[] series, long[] ts, Column values) {
        if (series.length != ts.length)
            throw new IllegalArgumentException("series and timestamps differ in length");
        return sameLength(ts, values);
    }

    private static int sameLength(long[] series, long[] ts, float[] values) {
        if (series.length != ts.length)
            throw new IllegalArgumentException("series and timestamps differ in length");
        return sameLength(ts, values);
    }
}
