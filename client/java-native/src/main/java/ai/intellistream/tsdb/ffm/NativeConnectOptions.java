// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.ffm;

import ai.intellistream.tsdb.ConnectOptions;
import ai.intellistream.tsdb.Status;
import ai.intellistream.tsdb.TlsOptions;
import ai.intellistream.tsdb.TsdbException;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Objects;

/**
 * Immutable connection options for {@link NativeTsdbClient}: RDMA verbs transport selection, SCRAM-SHA-256
 * authentication, timeouts, retry budget, compression level, and TLS guard.
 *
 * <pre>{@code
 * NativeConnectOptions opts = NativeConnectOptions.rdmaAuto()
 *         .user("acme/ingest")
 *         .password("s3cret")
 *         .compressionLevel(-1)
 *         .requestTimeout(Duration.ofSeconds(10));
 * try (NativeTsdbClient c = NativeTsdbClient.connect("127.0.0.1", 7070, opts)) {
 *     System.out.println("Connected over " + c.transportName());
 * }
 * }</pre>
 */
public final class NativeConnectOptions {
    /** Client-side RDMA verbs transport mode ({@code TSDBC_RDMA_*} in {@code client/tsdb_client.h}). */
    public enum RdmaMode {
        /** Plain TCP only ({@code TSDBC_RDMA_OFF}). */
        OFF(NativeClientLib.RDMA_OFF),
        /** Attempt RDMA verbs upgrade if the server advertises it; fall back to TCP cleanly ({@code TSDBC_RDMA_AUTO}). */
        AUTO(NativeClientLib.RDMA_AUTO),
        /** Require RDMA verbs upgrade; fail connect if unavailable or refused ({@code TSDBC_RDMA_ON}). */
        ON(NativeClientLib.RDMA_ON);

        private final int code;

        RdmaMode(int code) {
            this.code = code;
        }

        /**
         * Native C enum value ({@code TSDBC_RDMA_*}).
         *
         * @return 0 for OFF, 1 for AUTO, 2 for ON
         */
        public int code() {
            return code;
        }
    }

    /** Default connect timeout (10 s, matching {@link ConnectOptions} and {@code TSDBC_CONNECT_TIMEOUT_MS}). */
    public static final Duration DEFAULT_CONNECT_TIMEOUT = Duration.ofSeconds(10);
    /** Default retry budget for HA {@code MOVED}/{@code UNAVAILABLE} replies (30 s, matching {@code TSDB_BUDGET_MS}). */
    public static final Duration DEFAULT_RETRY_BUDGET = Duration.ofSeconds(30);
    /** Default zstd insert compression level (-1; 0 sends plain uncompressed arrays). */
    public static final int DEFAULT_COMPRESSION_LEVEL = -1;

    private static final NativeConnectOptions DEFAULTS = new NativeConnectOptions(
            null, null, null, false, DEFAULT_CONNECT_TIMEOUT, Duration.ZERO, DEFAULT_RETRY_BUDGET,
            DEFAULT_COMPRESSION_LEVEL, RdmaMode.OFF, null, 0, null);

    private final String user;
    private final String password;
    private final Path passwordFile;
    private final boolean requireAuth;
    private final Duration connectTimeout;
    private final Duration requestTimeout;
    private final Duration retryBudget;
    private final int compressionLevel;
    private final RdmaMode rdmaMode;
    private final String rdmaDev;
    private final int rdmaPollUs;
    private final TlsOptions tls;

    private NativeConnectOptions(String user, String password, Path passwordFile, boolean requireAuth,
            Duration connectTimeout, Duration requestTimeout, Duration retryBudget, int compressionLevel,
            RdmaMode rdmaMode, String rdmaDev, int rdmaPollUs, TlsOptions tls) {
        this.user = user;
        this.password = password;
        this.passwordFile = passwordFile;
        this.requireAuth = requireAuth;
        this.connectTimeout = connectTimeout;
        this.requestTimeout = requestTimeout;
        this.retryBudget = retryBudget;
        this.compressionLevel = compressionLevel;
        this.rdmaMode = rdmaMode;
        this.rdmaDev = rdmaDev;
        this.rdmaPollUs = rdmaPollUs;
        this.tls = tls;
    }

    /**
     * Default options: plain TCP, no login, 10 s connect timeout, infinite request timeout, zstd level -1.
     *
     * @return default options
     */
    public static NativeConnectOptions defaults() {
        return DEFAULTS;
    }

    /**
     * Default options with {@link RdmaMode#AUTO} (upgrades to RDMA verbs if advertised, else TCP).
     *
     * @return options with RDMA AUTO
     */
    public static NativeConnectOptions rdmaAuto() {
        return DEFAULTS.rdmaMode(RdmaMode.AUTO);
    }

    /**
     * Default options with {@link RdmaMode#ON} (requires RDMA verbs).
     *
     * @return options with RDMA ON
     */
    public static NativeConnectOptions rdmaOn() {
        return DEFAULTS.rdmaMode(RdmaMode.ON);
    }

    /**
     * Sets the SCRAM-SHA-256 user name.
     *
     * @param user the user name
     * @return updated options
     */
    public NativeConnectOptions user(String user) {
        return new NativeConnectOptions(Objects.requireNonNull(user, "user"), password, passwordFile, requireAuth,
                connectTimeout, requestTimeout, retryBudget, compressionLevel, rdmaMode, rdmaDev, rdmaPollUs, tls);
    }

    /**
     * Sets the user's password (1 to {@link ConnectOptions#PASSWORD_MAX} UTF-8 bytes without NUL).
     *
     * @param password the password
     * @return updated options
     */
    public NativeConnectOptions password(String password) {
        Objects.requireNonNull(password, "password");
        byte[] utf8 = password.getBytes(StandardCharsets.UTF_8);
        if (utf8.length == 0 || utf8.length > ConnectOptions.PASSWORD_MAX || password.indexOf('\0') >= 0) {
            Arrays.fill(utf8, (byte) 0);
            throw new IllegalArgumentException(
                    "password must be 1 to " + ConnectOptions.PASSWORD_MAX + " UTF-8 bytes without NUL");
        }
        Arrays.fill(utf8, (byte) 0);
        return new NativeConnectOptions(user, password, passwordFile, requireAuth, connectTimeout, requestTimeout,
                retryBudget, compressionLevel, rdmaMode, rdmaDev, rdmaPollUs, tls);
    }

    /**
     * Sets the user's password from a character array.
     *
     * @param password the password characters
     * @return updated options
     */
    public NativeConnectOptions password(char[] password) {
        return password(new String(Objects.requireNonNull(password, "password")));
    }

    /**
     * Reads the password from the first line of {@code file} inside {@code libtsdbclient}.
     *
     * @param file path to the password file
     * @return updated options
     */
    public NativeConnectOptions passwordFile(Path file) {
        return new NativeConnectOptions(user, password, Objects.requireNonNull(file, "file"), requireAuth,
                connectTimeout, requestTimeout, retryBudget, compressionLevel, rdmaMode, rdmaDev, rdmaPollUs, tls);
    }

    /**
     * Refuses a server started with {@code --no-auth} ({@link Status#ERR_AUTH}).
     *
     * @param requireAuth whether authentication is required
     * @return updated options
     */
    public NativeConnectOptions requireAuth(boolean requireAuth) {
        return new NativeConnectOptions(user, password, passwordFile, requireAuth, connectTimeout, requestTimeout,
                retryBudget, compressionLevel, rdmaMode, rdmaDev, rdmaPollUs, tls);
    }

    /**
     * Connect timeout; {@link Duration#ZERO} waits as long as the OS kernel does.
     *
     * @param timeout non-negative timeout
     * @return updated options
     */
    public NativeConnectOptions connectTimeout(Duration timeout) {
        return new NativeConnectOptions(user, password, passwordFile, requireAuth, checkDuration(timeout),
                requestTimeout, retryBudget, compressionLevel, rdmaMode, rdmaDev, rdmaPollUs, tls);
    }

    /**
     * Per-request send/receive timeout; {@link Duration#ZERO} (default) waits without limit.
     *
     * @param timeout non-negative timeout
     * @return updated options
     */
    public NativeConnectOptions requestTimeout(Duration timeout) {
        return new NativeConnectOptions(user, password, passwordFile, requireAuth, connectTimeout,
                checkDuration(timeout), retryBudget, compressionLevel, rdmaMode, rdmaDev, rdmaPollUs, tls);
    }

    /**
     * Retry budget for cluster {@code MOVED} and {@code UNAVAILABLE} replies; {@link Duration#ZERO} disables retries.
     *
     * @param budget non-negative retry budget
     * @return updated options
     */
    public NativeConnectOptions retryBudget(Duration budget) {
        return new NativeConnectOptions(user, password, passwordFile, requireAuth, connectTimeout, requestTimeout,
                checkDuration(budget), compressionLevel, rdmaMode, rdmaDev, rdmaPollUs, tls);
    }

    /**
     * Insert wire compression level (zstd; default {@code -1}, {@code 0} disables compression for plain arrays).
     *
     * @param level zstd level or 0
     * @return updated options
     */
    public NativeConnectOptions compressionLevel(int level) {
        return new NativeConnectOptions(user, password, passwordFile, requireAuth, connectTimeout, requestTimeout,
                retryBudget, level, rdmaMode, rdmaDev, rdmaPollUs, tls);
    }

    /**
     * Selects the RDMA verbs transport mode ({@link RdmaMode#OFF}, {@link RdmaMode#AUTO}, or {@link RdmaMode#ON}).
     *
     * @param mode RDMA mode
     * @return updated options
     */
    public NativeConnectOptions rdmaMode(RdmaMode mode) {
        return new NativeConnectOptions(user, password, passwordFile, requireAuth, connectTimeout, requestTimeout,
                retryBudget, compressionLevel, Objects.requireNonNull(mode, "rdmaMode"), rdmaDev, rdmaPollUs, tls);
    }

    /**
     * Pins a specific InfiniBand/RoCE device ({@code "DEV"} or {@code "DEV:PORT"}); {@code null} picks the first
     * active port.
     *
     * @param dev device specification or {@code null}
     * @return updated options
     */
    public NativeConnectOptions rdmaDev(String dev) {
        return new NativeConnectOptions(user, password, passwordFile, requireAuth, connectTimeout, requestTimeout,
                retryBudget, compressionLevel, rdmaMode, dev, rdmaPollUs, tls);
    }

    /**
     * Busy-poll CQ duration in microseconds before blocking in {@code poll()}; {@code 0} uses the C client default
     * (25 us).
     *
     * @param pollUs non-negative microseconds
     * @return updated options
     */
    public NativeConnectOptions rdmaPollUs(int pollUs) {
        if (pollUs < 0)
            throw new IllegalArgumentException("negative rdmaPollUs: " + pollUs);
        return new NativeConnectOptions(user, password, passwordFile, requireAuth, connectTimeout, requestTimeout,
                retryBudget, compressionLevel, rdmaMode, rdmaDev, pollUs, tls);
    }

    /**
     * Configures TLS options. {@code libtsdbclient} currently supports plaintext TCP and RDMA verbs; passing a
     * non-null {@link TlsOptions} fails connect with {@link Status#ERR_INVALID} rather than silently downgrading to
     * cleartext.
     *
     * @param tls TLS options or {@code null}
     * @return updated options
     */
    public NativeConnectOptions tls(TlsOptions tls) {
        return new NativeConnectOptions(user, password, passwordFile, requireAuth, connectTimeout, requestTimeout,
                retryBudget, compressionLevel, rdmaMode, rdmaDev, rdmaPollUs, tls);
    }

    /**
     * Returns the configured user name.
     *
     * @return configured user name, or {@code null}
     */
    public String user() {
        return user;
    }

    /**
     * Returns the configured password file.
     *
     * @return configured password file, or {@code null}
     */
    public Path passwordFile() {
        return passwordFile;
    }

    /**
     * Returns whether authentication is required.
     *
     * @return whether authentication is required
     */
    public boolean requireAuth() {
        return requireAuth;
    }

    /**
     * Returns the connect timeout.
     *
     * @return connect timeout
     */
    public Duration connectTimeout() {
        return connectTimeout;
    }

    /**
     * Returns the per-request timeout.
     *
     * @return per-request timeout
     */
    public Duration requestTimeout() {
        return requestTimeout;
    }

    /**
     * Returns the cluster retry budget.
     *
     * @return cluster retry budget
     */
    public Duration retryBudget() {
        return retryBudget;
    }

    /**
     * Returns the zstd insert compression level.
     *
     * @return zstd insert compression level (0 = uncompressed)
     */
    public int compressionLevel() {
        return compressionLevel;
    }

    /**
     * Returns the configured RDMA transport mode.
     *
     * @return configured RDMA mode
     */
    public RdmaMode rdmaMode() {
        return rdmaMode;
    }

    /**
     * Returns the pinned RDMA device specification.
     *
     * @return pinned RDMA device spec, or {@code null}
     */
    public String rdmaDev() {
        return rdmaDev;
    }

    /**
     * Returns the CQ busy-poll duration in microseconds.
     *
     * @return CQ busy-poll duration in microseconds (0 = default)
     */
    public int rdmaPollUs() {
        return rdmaPollUs;
    }

    /**
     * Returns the configured TLS options.
     *
     * @return TLS options, or {@code null}
     */
    public TlsOptions tlsOptions() {
        return tls;
    }

    String passwordInternal() {
        return password;
    }

    void validate() throws TsdbException {
        if (tls != null) {
            throw new TsdbException(Status.ERR_INVALID,
                    "TLS is not yet supported by libtsdbclient; use TsdbClient for TLS connections", null);
        }
        if (user != null && password == null && passwordFile == null) {
            throw new TsdbException(Status.ERR_INVALID, "a user requires a password or passwordFile", null);
        }
        if (user != null && user.indexOf('\0') >= 0) {
            throw new TsdbException(Status.ERR_INVALID, "user contains a NUL character", null);
        }
        if (rdmaDev != null && rdmaDev.indexOf('\0') >= 0) {
            throw new TsdbException(Status.ERR_INVALID, "rdmaDev contains a NUL character", null);
        }
    }

    private static Duration checkDuration(Duration d) {
        if (Objects.requireNonNull(d, "timeout").isNegative())
            throw new IllegalArgumentException("negative duration: " + d);
        return d;
    }

    @Override
    public String toString() {
        return "NativeConnectOptions[user=" + user + ", password=" + (password != null ? "(hidden)" : "null")
                + ", passwordFile=" + passwordFile + ", requireAuth=" + requireAuth
                + ", connectTimeout=" + connectTimeout + ", requestTimeout=" + requestTimeout
                + ", retryBudget=" + retryBudget + ", compressionLevel=" + compressionLevel
                + ", rdmaMode=" + rdmaMode + ", rdmaDev=" + rdmaDev + ", rdmaPollUs=" + rdmaPollUs
                + ", tls=" + tls + "]";
    }
}
