// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

/**
 * Active rule-based age summarization default ({@code tsdb_summary_rule}).
 *
 * @param id monotonic per-volume summary rule id (&gt;= 1)
 * @param volume volume index (0 = root)
 * @param flags 0 (future-only) or {@link #FLAG_EXISTING} (existing + future)
 * @param selKind selector kind ({@link #SEL_ALL} .. {@link #SEL_GLOB})
 * @param firstId first local series id created after the rule ({@code 0} when read over the wire)
 * @param policy summary policy applied by the rule
 * @param pattern selector pattern (empty for {@link #SEL_ALL})
 */
public record SummaryRule(
        long id,
        int volume,
        int flags,
        int selKind,
        int firstId,
        SummaryPolicy policy,
        String pattern) {
    /** Matches every series in the volume. */
    public static final int SEL_ALL = LossyRule.SEL_ALL;
    /** Matches series whose name starts with the pattern. */
    public static final int SEL_PREFIX = LossyRule.SEL_PREFIX;
    /** Matches the series whose name equals the pattern. */
    public static final int SEL_NAME = LossyRule.SEL_NAME;
    /** Matches series whose name matches the glob pattern. */
    public static final int SEL_GLOB = LossyRule.SEL_GLOB;

    /** Rule applies to existing series as well as future series. */
    public static final int FLAG_EXISTING = LossyRule.FLAG_EXISTING;
    /** Sentinel volume selecting every volume. */
    public static final int ALL_VOLUMES = LossyRule.ALL_VOLUMES;
    /** Maximum selector pattern buffer size including NUL terminator. */
    public static final int PAT_MAX = LossyRule.PAT_MAX;

    /** Convenience constructor for wire-decoded rules where {@code firstId} is omitted. */
    public SummaryRule(long id, int volume, int flags, int selKind, SummaryPolicy policy, String pattern) {
        this(id, volume, flags, selKind, 0, policy, pattern);
    }

    /** Returns whether the rule also applies to series that existed before it was added. */
    public boolean existing() {
        return (flags & FLAG_EXISTING) != 0;
    }

    /** Returns a human-readable selector string matching {@link LossyRule#selector()}. */
    public String selector() {
        return switch (selKind) {
            case SEL_ALL -> "all";
            case SEL_PREFIX -> "prefix:" + pattern;
            case SEL_NAME -> "name:" + pattern;
            case SEL_GLOB -> "glob:" + pattern;
            default -> "unknown:" + pattern;
        };
    }
}
