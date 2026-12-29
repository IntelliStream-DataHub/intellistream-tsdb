// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * The reply of {@link TsdbClient#topology()}: the nodes and volumes a server lists (protocol 13). A single server
 * lists itself.
 *
 * @param generation a number that changes when the answer does
 * @param nodes the nodes
 * @param volumes the volumes
 */
public record Topology(long generation, List<Node> nodes, List<Vol> volumes) {
    /** The volume has a storage outage ({@code TSDB_HEALTH_*}: 0 healthy, 1 degraded, 2 unavailable). */
    public static final int HEALTH_UNAVAILABLE = 2;
    /** Protocol 19 {@code marginFlags}: {@code youngMargin} does not apply (shared or standalone volume). */
    public static final int YOUNG_NA = 1;
    /** Protocol 19 {@code settledTier}: not an erasure-coded volume. */
    public static final int TIER_NONE = 0;
    /** Protocol 19 {@code settledTier}: healthy settled tier. */
    public static final int TIER_OK = 1;
    /** Protocol 19 {@code settledTier}: fewer than k stripe positions reachable (retryable). */
    public static final int TIER_UNAVAILABLE = 2;
    /** Protocol 19 {@code settledTier}: settled corruption detected. */
    public static final int TIER_CORRUPT = 3;
    /** Protocol 19 {@code settledTier}: more than m positions declared destroyed (permanent). */
    public static final int TIER_LOST = 4;

    /**
     * A node of the cluster.
     *
     * @param nodeId the node's id
     * @param alive whether the cluster sees it alive
     * @param addr its address; empty: the node this answer came from
     */
    public record Node(long nodeId, boolean alive, String addr) {
    }

    /**
     * A volume.
     *
     * @param vol the volume's number
     * @param role {@code TSDB_ROLE_*}
     * @param health {@code TSDB_HEALTH_*}
     * @param epoch the volume's epoch
     * @param reason {@code TSDB_WHY_*} when not available
     * @param domain the storage domain, 0xffff when unknown
     * @param sinceMs since when the health has held, ms
     * @param owner the node id of this entry's member: the owner for an OWNER entry; on a cluster node a STANDBY or
     *        FOLLOWER entry names its replica (the volume's leader is the entry whose role is OWNER)
     * @param server the server (a node's index)
     * @param addr the client address of this entry's member, empty: this node
     * @param path the volume's directory; empty unless the user is a superuser
     * @param youngMargin protocol >= 19: ISR size - 1 (0 when {@code (marginFlags & YOUNG_NA) != 0})
     * @param settledMargin protocol >= 19: present stripe positions - k (0 when {@code settledTier == TIER_NONE})
     * @param settledTier protocol >= 19: {@code TIER_*}
     * @param marginFlags protocol >= 19: {@code YOUNG_NA}
     */
    public record Vol(int vol, int role, int health, long epoch, int reason, int domain, long sinceMs, long owner,
            int server, String addr, String path, int youngMargin, int settledMargin, int settledTier,
            int marginFlags) {
        /** Backward-compatible 11-argument constructor (protocol 13..18 defaults for margins). */
        public Vol(int vol, int role, int health, long epoch, int reason, int domain, long sinceMs, long owner,
                int server, String addr, String path) {
            this(vol, role, health, epoch, reason, domain, sinceMs, owner, server, addr, path, 0, 0, TIER_NONE,
                    YOUNG_NA);
        }
    }

    /** Decodes a TOPOLOGY reply for protocol 13..18; {@code null} when malformed. */
    static Topology decode(ByteBuffer body) {
        return decode(body, 13);
    }

    /** Decodes a TOPOLOGY reply for the negotiated protocol version; {@code null} when malformed. */
    static Topology decode(ByteBuffer body, int proto) {
        ByteBuffer b = body.slice().order(ByteOrder.LITTLE_ENDIAN);
        try {
            long generation = b.getLong();
            long nn = ErrorInfo.u32(b);
            if (nn > 4096 || b.remaining() < nn * 7)
                return null;
            List<Node> nodes = new ArrayList<>((int) nn);
            for (long i = 0; i < nn; i++) {
                long id = ErrorInfo.u32(b);
                boolean alive = b.get() != 0;
                nodes.add(new Node(id, alive, ErrorInfo.addr(b, ErrorInfo.u16(b))));
            }
            long nv = ErrorInfo.u32(b);
            int extra = proto >= 19 ? 6 : 0;
            if (nv > 65535 || b.remaining() < nv * (30L + extra))
                return null;
            List<Vol> vols = new ArrayList<>((int) nv);
            for (long i = 0; i < nv; i++) {
                int vol = ErrorInfo.u16(b);
                int role = b.get() & 0xff, health = b.get() & 0xff;
                long epoch = ErrorInfo.u32(b);
                int reason = b.get() & 0xff;
                b.get();
                int domain = ErrorInfo.u16(b);
                long since = b.getLong();
                long owner = ErrorInfo.u32(b);
                int server = ErrorInfo.u16(b);
                String addr = ErrorInfo.addr(b, ErrorInfo.u16(b));
                int pl = ErrorInfo.u16(b);
                if (pl > 4096 || b.remaining() < pl + extra)
                    return null;
                byte[] p = new byte[pl];
                b.get(p);
                int ym = 0, sm = 0, st = TIER_NONE, mf = YOUNG_NA;
                if (extra > 0) {
                    ym = b.getShort();
                    sm = b.getShort();
                    st = b.get() & 0xff;
                    mf = b.get() & 0xff;
                }
                vols.add(new Vol(vol, role, health, epoch, reason, domain, since, owner, server, addr,
                        new String(p, StandardCharsets.UTF_8), ym, sm, st, mf));
            }
            return b.hasRemaining() ? null : new Topology(generation, List.copyOf(nodes), List.copyOf(vols));
        } catch (java.nio.BufferUnderflowException | IllegalArgumentException e) {
            return null;
        }
    }
}
