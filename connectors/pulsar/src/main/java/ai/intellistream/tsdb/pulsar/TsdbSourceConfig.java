// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.pulsar;

import ai.intellistream.tsdb.ConnectOptions;
import ai.intellistream.tsdb.Selector;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.pulsar.io.common.IOConfigUtils;
import org.apache.pulsar.io.core.SourceContext;
import org.apache.pulsar.io.core.annotations.FieldDoc;

/**
 * Configuration of {@link TsdbSource}, read from the source's {@code --source-config} (JSON or YAML map) and, for
 * {@code password}, from Pulsar's secrets.
 *
 * <p>Unknown keys are an error so misspelt options fail fast at startup.
 */
public class TsdbSourceConfig {
    /** tsdbd user to log in as; must own the configured durable slot (empty for {@code --no-auth}). */
    @FieldDoc(required = false, defaultValue = "",
            help = "tsdbd user to log in as (must own the slot); empty for --no-auth")
    public String user = "";

    /** User password, read from Pulsar secrets ({@code --secrets '{"password": ...}'}), never from plain config. */
    @FieldDoc(required = false, defaultValue = "", sensitive = true,
            help = "password from Pulsar secrets; never in plain config; use passwordFile for process runtimes")
    public String password = "";

    /** Path to a file (mode 0600) whose first line is the password, re-read on every (re)connect. */
    @FieldDoc(required = false, defaultValue = "",
            help = "file whose first line is the password, re-read at every connect")
    public String passwordFile = "";

    /** tsdbd endpoints to stream the change feed from ({@code host[:port]} separated by commas). */
    @FieldDoc(required = false, defaultValue = "127.0.0.1",
            help = "tsdbd endpoints (host[:port], comma separated) to stream the change feed from")
    public String hosts = "127.0.0.1";

    /** Optional separate tsdbd endpoints for slot operations and advances (defaults to {@link #hosts}). */
    @FieldDoc(required = false, defaultValue = "",
            help = "tsdbd endpoints for slot create/reset/advance when hosts are read-only followers; empty uses hosts")
    public String slotHosts = "";

    /** Default port for endpoints in {@link #hosts} and {@link #slotHosts} that omit a port. */
    @FieldDoc(required = false, defaultValue = "7070", help = "default port for endpoints without a port")
    public int port = 7070;

    /** Name of the durable change-feed slot (required). */
    @FieldDoc(required = true, defaultValue = "", help = "durable change-feed slot name (required)")
    public String slot = "";

    /** Create the durable slot at startup if it does not already exist. */
    @FieldDoc(required = false, defaultValue = "false",
            help = "create the durable slot at start if it does not exist")
    public boolean createSlot = false;

    /** Allow streaming from an in-sync replica in replicated cluster mode ({@code TSDB_FEED_REPLICA_OK}). */
    @FieldDoc(required = false, defaultValue = "false",
            help = "allow streaming from an in-sync replica in cluster mode")
    public boolean replicaOk = false;

    /** Exact series names to follow (added together with {@link #seriesPrefixes}, {@link #seriesGlobs}, {@link #seriesPattern}). */
    @FieldDoc(required = false, defaultValue = "", help = "exact series names to follow")
    public List<String> series = new ArrayList<>();

    /** Series name prefixes to follow. */
    @FieldDoc(required = false, defaultValue = "", help = "series name prefixes to follow")
    public List<String> seriesPrefixes = new ArrayList<>();

    /** Series name glob patterns matched server-side ({@code glob:} selectors). */
    @FieldDoc(required = false, defaultValue = "", help = "series glob patterns matched server-side")
    public List<String> seriesGlobs = new ArrayList<>();

    /** Java regular expression applied client-side to the whole series name. */
    @FieldDoc(required = false, defaultValue = "", help = "Java regex applied to the whole series name")
    public String seriesPattern = "";

    /** Default Pulsar output topic (required). */
    @FieldDoc(required = true, defaultValue = "", help = "default output topic (required)")
    public String topic = "";

    /** Optional prefix-to-topic routing map (longest matching prefix wins). */
    @FieldDoc(required = false, defaultValue = "",
            help = "prefix-to-topic routing map (longest matching prefix wins)")
    public Map<String, String> topics = new HashMap<>();

    /** Output format: {@code avro} (default) or {@code json}. */
    @FieldDoc(required = false, defaultValue = "avro", help = "output format: avro or json")
    public String format = "avro";

    /** Start position when creating a new slot: {@code head} (default) or {@code oldest}. */
    @FieldDoc(required = false, defaultValue = "head", help = "initial position for a new slot: head or oldest")
    public String start = "head";

    /** Behavior on {@code FEED_GONE} (or invalidated/missing slot): {@code fail} (default) or {@code resync}. */
    @FieldDoc(required = false, defaultValue = "fail", help = "action on FEED_GONE: fail or resync")
    public String onGone = "fail";

    /** Behavior on {@code FEED_RESET}: {@code fail} (default) or {@code resync}. */
    @FieldDoc(required = false, defaultValue = "fail", help = "action on FEED_RESET: fail or resync")
    public String onReset = "fail";

    /**
     * Behavior on a series rights denial ({@code ERR_DENIED}) on the feed stream: {@code fail} (default),
     * {@code resync}, or {@code ignore}. Note: Protocol 19 {@code tsdbd} enforces read rights per event without
     * mid-stream {@code GRANTED}/{@code REVOKED} frames; {@code ERR_AUTH} (dropped user / bad password) is always fatal.
     */
    @FieldDoc(required = false, defaultValue = "fail", help = "action on rights denial: fail, resync, or ignore")
    public String onRightsChange = "fail";

    /** Maximum records handed to Pulsar and awaiting acknowledgement before pausing reads. */
    @FieldDoc(required = false, defaultValue = "50000", help = "max unacknowledged records in flight")
    public int maxInFlightRecords = 50_000;

    /** Maximum bytes handed to Pulsar and awaiting acknowledgement before pausing reads. */
    @FieldDoc(required = false, defaultValue = "67108864", help = "max unacknowledged bytes in flight")
    public long maxInFlightBytes = 64L << 20;

    /** How often acknowledged cursors are sent to the durable slot ({@code FEED_ADVANCE}), in ms. */
    @FieldDoc(required = false, defaultValue = "1000", help = "slot advance interval in ms")
    public long advanceMs = 1000;

    /** Connect timeout in ms. */
    @FieldDoc(required = false, defaultValue = "10000", help = "connect timeout in ms")
    public long connectTimeoutMs = 10_000;

    /** Request timeout for control/query calls (slot ops, resync queries) in ms; 0 disables timeout. */
    @FieldDoc(required = false, defaultValue = "30000", help = "control request timeout in ms")
    public long requestTimeoutMs = 30_000;

    /** First reconnect retry delay in ms. */
    @FieldDoc(required = false, defaultValue = "100", help = "first retry delay in ms")
    public long retryInitialMs = 100;

    /** Maximum reconnect retry delay in ms. */
    @FieldDoc(required = false, defaultValue = "30000", help = "longest retry delay in ms")
    public long retryMaxMs = 30_000;

    /** Jitter fraction for retry backoff (0..1). */
    @FieldDoc(required = false, defaultValue = "0.2", help = "jitter fraction (0..1) for retry delays")
    public double retryJitter = 0.2;

    /** How long {@code close()} waits for background threads to finish. */
    @FieldDoc(required = false, defaultValue = "10000", help = "close timeout in ms")
    public long closeTimeoutMs = 10_000;

    private SeriesSelection selection;
    private List<Map.Entry<String, String>> sortedTopics;

    /**
     * Loads and validates configuration without Pulsar secrets.
     *
     * @param map configuration map
     * @return validated config
     */
    public static TsdbSourceConfig load(Map<String, Object> map) {
        return load(map, null);
    }

    /**
     * Loads and validates configuration, reading sensitive fields from Pulsar secrets when {@code ctx != null}.
     *
     * @param map configuration map
     * @param ctx Pulsar source context (may be null)
     * @return validated config
     */
    public static TsdbSourceConfig load(Map<String, Object> map, SourceContext ctx) {
        Map<String, Object> m = map == null ? Map.of() : map;
        require(!m.containsKey("password"), "password belongs in the source's secrets (--secrets '{\"password\": ...}'), "
                + "not in its configuration; or use passwordFile");
        for (String k : List.of("series", "seriesPrefixes", "seriesGlobs")) {
            if (m.get(k) instanceof String one) {
                require(one.indexOf(',') < 0, k + " is one string with a comma: give a JSON list");
                m = new HashMap<>(m);
                m.put(k, List.of(one));
            }
        }
        TsdbSourceConfig c;
        try {
            c = ctx == null
                    ? new ObjectMapper().enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                            .convertValue(m, TsdbSourceConfig.class)
                    : IOConfigUtils.loadWithSecrets(m, TsdbSourceConfig.class, ctx);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("tsdb source config: " + e.getMessage(), e);
        }
        c.validate();
        return c;
    }

    /** Validates every option and builds cached selection/topic structures. */
    public void validate() {
        require(port >= 1 && port <= 65535, "port must be 1..65535");
        parseEndpoints(hosts, "hosts");
        if (slotHosts != null && !slotHosts.isBlank())
            parseEndpoints(slotHosts, "slotHosts");
        require(slot != null && !slot.isEmpty() && slot.indexOf('\0') < 0
                && slot.getBytes(StandardCharsets.UTF_8).length <= 128,
                "slot is required (1..128 UTF-8 bytes, no NUL)");
        require(topic != null && !topic.isBlank(), "topic is required");
        if (user == null)
            user = "";
        if (password == null)
            password = "";
        if (passwordFile == null)
            passwordFile = "";
        if (user.isEmpty()) {
            require(password.isEmpty() && passwordFile.isEmpty(), "password or passwordFile given without user");
        } else {
            require(password.isEmpty() != passwordFile.isEmpty(),
                    "give either password (secret) or passwordFile with user, not both or neither");
            ConnectOptions.defaults().user(user); /* validate username rules at startup */
            if (!password.isEmpty())
                ConnectOptions.defaults().password(password); /* validate password rules at startup */
            else
                readPasswordFile(passwordFile);
        }
        format = format == null ? "avro" : format.trim().toLowerCase(Locale.ROOT);
        require(format.equals("avro") || format.equals("json"), "format must be avro or json");
        start = start == null ? "head" : start.trim().toLowerCase(Locale.ROOT);
        require(start.equals("head") || start.equals("oldest"), "start must be head or oldest");
        onGone = onGone == null ? "fail" : onGone.trim().toLowerCase(Locale.ROOT);
        require(onGone.equals("fail") || onGone.equals("resync"), "onGone must be fail or resync");
        onReset = onReset == null ? "fail" : onReset.trim().toLowerCase(Locale.ROOT);
        require(onReset.equals("fail") || onReset.equals("resync"), "onReset must be fail or resync");
        onRightsChange = onRightsChange == null ? "fail" : onRightsChange.trim().toLowerCase(Locale.ROOT);
        require(onRightsChange.equals("fail") || onRightsChange.equals("resync") || onRightsChange.equals("ignore"),
                "onRightsChange must be fail, resync, or ignore");
        require(maxInFlightRecords >= 1, "maxInFlightRecords must be >= 1");
        require(maxInFlightBytes >= 1024, "maxInFlightBytes must be >= 1024");
        require(advanceMs >= 10, "advanceMs must be >= 10");
        require(connectTimeoutMs >= 1, "connectTimeoutMs must be >= 1");
        require(requestTimeoutMs >= 0, "requestTimeoutMs must be >= 0");
        require(retryInitialMs >= 1 && retryMaxMs >= retryInitialMs, "retryMaxMs must be >= retryInitialMs >= 1");
        require(retryJitter >= 0.0 && retryJitter <= 1.0 && !Double.isNaN(retryJitter),
                "retryJitter must be in 0..1");
        require(closeTimeoutMs >= 1, "closeTimeoutMs must be >= 1");
        if (seriesGlobs != null) {
            for (String g : seriesGlobs)
                require(g != null && !g.isEmpty(), "seriesGlobs holds an empty pattern");
        }
        selection = new SeriesSelection(series, seriesPrefixes, seriesPattern, Map.of());
        List<Map.Entry<String, String>> tlist = new ArrayList<>();
        if (topics != null) {
            for (Map.Entry<String, String> e : topics.entrySet()) {
                require(e.getKey() != null && !e.getKey().isEmpty(), "topics holds an empty prefix");
                require(e.getValue() != null && !e.getValue().isBlank(), "topics[" + e.getKey() + "] is blank");
                tlist.add(Map.entry(e.getKey(), e.getValue().trim()));
            }
        }
        tlist.sort(Comparator.comparingInt((Map.Entry<String, String> e) -> e.getKey().length()).reversed());
        sortedTopics = tlist;
    }

    List<Map.Entry<String, Integer>> endpoints() {
        return parseEndpoints(hosts, "hosts");
    }

    List<Map.Entry<String, Integer>> slotEndpoints() {
        return (slotHosts != null && !slotHosts.isBlank()) ? parseEndpoints(slotHosts, "slotHosts") : endpoints();
    }

    ConnectOptions connectOptions() {
        ConnectOptions o = ConnectOptions.defaults()
                .connectTimeout(java.time.Duration.ofMillis(connectTimeoutMs))
                .requestTimeout(java.time.Duration.ofMillis(requestTimeoutMs));
        if (user == null || user.isEmpty())
            return o;
        o = o.user(user);
        return !password.isEmpty() ? o.password(password) : o.passwordFile(Path.of(passwordFile));
    }

    /** Connect options for long-lived streaming feed subscriptions (no per-frame request timeout). */
    ConnectOptions streamConnectOptions() {
        ConnectOptions o = ConnectOptions.defaults()
                .connectTimeout(java.time.Duration.ofMillis(connectTimeoutMs))
                .requestTimeout(java.time.Duration.ZERO);
        if (user == null || user.isEmpty())
            return o;
        o = o.user(user);
        return !password.isEmpty() ? o.password(password) : o.passwordFile(Path.of(passwordFile));
    }

    SeriesSelection selection() {
        if (selection == null)
            validate();
        return selection;
    }

    /**
     * Server-side selectors to pass to {@code FEED_SUBSCRIBE}. Empty means subscribe to all series (required when
     * {@code seriesPattern} is set or when no selection is configured).
     */
    Selector[] serverSelectors() {
        if (seriesPattern != null && !seriesPattern.isEmpty())
            return new Selector[0];
        List<Selector> out = new ArrayList<>();
        if (series != null)
            for (String s : series)
                out.add(Selector.name(s));
        if (seriesPrefixes != null)
            for (String p : seriesPrefixes)
                out.add(Selector.prefix(p));
        if (seriesGlobs != null)
            for (String g : seriesGlobs)
                out.add(Selector.glob(g));
        return out.toArray(new Selector[0]);
    }

    /** Client-side filter check: union of series, seriesPrefixes, seriesPattern, and seriesGlobs. */
    boolean matchesSeries(String name) {
        if (name == null)
            return false;
        boolean hasGlobs = seriesGlobs != null && !seriesGlobs.isEmpty();
        if (selection().isAll() && !hasGlobs)
            return true;
        if (!selection().isAll() && selection().matches(name))
            return true;
        if (hasGlobs) {
            for (String g : seriesGlobs)
                if (globMatches(g, name))
                    return true;
        }
        return false;
    }

    /** Picks the destination topic for a series name (longest matching prefix in {@link #topics}, else {@link #topic}). */
    String topicFor(String seriesName) {
        if (sortedTopics == null)
            validate();
        if (seriesName != null) {
            for (Map.Entry<String, String> e : sortedTopics)
                if (seriesName.startsWith(e.getKey()))
                    return e.getValue();
        }
        return topic;
    }

    boolean isAvro() {
        return "avro".equals(format);
    }

    private List<Map.Entry<String, Integer>> parseEndpoints(String spec, String field) {
        require(spec != null && !spec.isBlank(), field + " is empty");
        List<Map.Entry<String, Integer>> out = new ArrayList<>();
        for (String raw : spec.split(",")) {
            String s = raw.trim();
            require(!s.isEmpty(), field + " contains an empty entry");
            String h = s;
            int p = port;
            int colon = s.lastIndexOf(':');
            if (s.startsWith("[")) {
                int end = s.indexOf(']');
                require(end > 1, "bad IPv6 host in " + field + ": " + s);
                h = s.substring(1, end);
                if (end + 1 < s.length()) {
                    require(s.charAt(end + 1) == ':', "bad port in " + field + ": " + s);
                    p = parsePort(s.substring(end + 2), field);
                }
            } else if (colon > 0 && s.indexOf(':') == colon) {
                h = s.substring(0, colon);
                p = parsePort(s.substring(colon + 1), field);
            }
            require(!h.isBlank(), "empty host in " + field);
            out.add(Map.entry(h, p));
        }
        return out;
    }

    private static int parsePort(String s, String field) {
        try {
            int p = Integer.parseInt(s);
            require(p >= 1 && p <= 65535, "port out of range in " + field + ": " + s);
            return p;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("tsdb source config: bad port in " + field + ": " + s);
        }
    }

    private static String readPasswordFile(String path) {
        try {
            String content = Files.readString(Path.of(path), StandardCharsets.UTF_8);
            int nl = content.indexOf('\n');
            if (nl >= 0)
                content = content.substring(0, nl);
            if (content.endsWith("\r"))
                content = content.substring(0, content.length() - 1);
            require(!content.isEmpty(), "passwordFile is empty: " + path);
            return content;
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalArgumentException("tsdb source config: cannot read passwordFile " + path + ": " + e.getMessage(), e);
        }
    }

    /** Matches {@code pattern} against {@code text} over UTF-8 bytes with {@code *}, {@code ?}, and {@code \} escapes
     *  matching {@code lg_tokens} in {@code src/lossy.c}. */
    static boolean globMatches(String pattern, String text) {
        byte[] pb = pattern.getBytes(StandardCharsets.UTF_8);
        byte[] tb = text.getBytes(StandardCharsets.UTF_8);
        /* Tokenize pattern: 0 = literal byte, 1 = '?', 2 = '*' (collapsed). */
        int plen = pb.length;
        byte[] kind = new byte[plen];
        byte[] lit = new byte[plen];
        int nt = 0;
        for (int i = 0; i < plen; i++) {
            byte b = pb[i];
            byte k;
            if (b == '*') {
                if (nt > 0 && kind[nt - 1] == 2)
                    continue;
                k = 2;
            } else if (b == '?') {
                k = 1;
            } else {
                k = 0;
                if (b == '\\' && i + 1 < plen)
                    b = pb[++i];
            }
            kind[nt] = k;
            lit[nt] = b;
            nt++;
        }
        int pi = 0, ti = 0, star = -1, match = 0;
        while (ti < tb.length) {
            if (pi < nt && (kind[pi] == 1 || (kind[pi] == 0 && lit[pi] == tb[ti]))) {
                pi++;
                ti++;
            } else if (pi < nt && kind[pi] == 2) {
                star = pi++;
                match = ti;
            } else if (star >= 0) {
                pi = star + 1;
                ti = ++match;
            } else {
                return false;
            }
        }
        while (pi < nt && kind[pi] == 2)
            pi++;
        return pi == nt;
    }

    private static void require(boolean ok, String msg) {
        if (!ok)
            throw new IllegalArgumentException("tsdb source config: " + msg);
    }
}
