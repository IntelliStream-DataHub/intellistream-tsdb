// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

/**
 * Active rule-based lossy default ({@code tsdb_lossy_rule}).
 *
 * @param id       monotonic per-volume rule id (&gt;= 1)
 * @param volume   volume index (0 = root)
 * @param flags    0 (future-only) or {@link #FLAG_EXISTING} (existing + future)
 * @param selKind  selector kind ({@link #SEL_ALL} .. {@link #SEL_GLOB})
 * @param firstId  first local series id created after the rule
 * @param config   lossy setting applied by the rule
 * @param pattern  selector pattern (empty for {@link #SEL_ALL})
 */
public record LossyRule(
        long id,
        int volume,
        int flags,
        int selKind,
        int firstId,
        LossyConfig config,
        String pattern) {
    public static final int SEL_ALL = 0;
    public static final int SEL_PREFIX = 1;
    public static final int SEL_NAME = 2;
    public static final int SEL_GLOB = 3;

    public static final int FLAG_EXISTING = 1;
    public static final int ALL_VOLUMES = 0xffff;
    public static final int PAT_MAX = 1024;

    public boolean existing() {
        return (flags & FLAG_EXISTING) != 0;
    }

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
