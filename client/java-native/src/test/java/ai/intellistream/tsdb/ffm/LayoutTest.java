// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.ffm;

import ai.intellistream.tsdb.ValueType;

import java.io.IOException;
import java.lang.foreign.MemoryLayout;
import java.lang.foreign.PaddingLayout;
import java.lang.foreign.StructLayout;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Verifies that every Panama FFM {@link StructLayout} and enum constant in {@link NativeClientLib} matches the C
 * compiler's ABI layout of {@code client/tsdb_client.h} and {@code include/tsdb.h}.
 */
class LayoutTest {
    @TempDir
    Path tmp;

    @Test
    void structsAndEnumsMatchCompiler() throws IOException, InterruptedException {
        Path src = Paths.get("src/test/c/layouts.c").toAbsolutePath();
        String inc = System.getProperty("tsdb.include", Paths.get("../../include").toAbsolutePath().toString());
        String cInc = System.getProperty("tsdb.client.include", Paths.get("../../client").toAbsolutePath().toString());
        Path bin = tmp.resolve("layouts");
        ProcessBuilder pb = new ProcessBuilder(
                "cc", "-std=gnu11", "-I" + inc, "-I" + cInc, "-o", bin.toString(), src.toString())
                .redirectErrorStream(true);
        pb.environment().keySet().removeIf(k -> k.equals("LD_PRELOAD") || k.endsWith("SAN_OPTIONS"));
        Process cc = pb.start();
        String ccOut = new String(cc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, cc.waitFor(), ccOut);

        ProcessBuilder runPb = new ProcessBuilder(bin.toString()).redirectErrorStream(true);
        runPb.environment().keySet().removeIf(k -> k.equals("LD_PRELOAD") || k.endsWith("SAN_OPTIONS"));
        Process run = runPb.start();
        String out = new String(run.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, run.waitFor(), out);

        Map<String, Long> c = new HashMap<>();
        for (String line : out.split("\n")) {
            String trimmed = line.trim();
            if (trimmed.isEmpty())
                continue;
            String[] kv = trimmed.split(" ");
            c.put(kv[0], Long.parseLong(kv[1]));
        }

        assertEquals(4L, c.get("enum"), "C enum size");
        for (StructLayout s : NativeClientLib.ALL_STRUCTS) {
            String name = s.name().orElseThrow();
            assertNotNull(c.get(name), "missing struct size for " + name);
            assertEquals(c.get(name), s.byteSize(), name + " byteSize");
            for (MemoryLayout m : s.memberLayouts()) {
                if (m instanceof PaddingLayout)
                    continue;
                String field = name + "." + m.name().orElseThrow();
                assertNotNull(c.get(field), "missing offset for " + field);
                assertEquals(c.get(field), NativeClientLib.offset(s, m.name().get()), field + " offset");
            }
        }
        assertEquals(c.get("rdma.OFF"), (long) NativeConnectOptions.RdmaMode.OFF.code());
        assertEquals(c.get("rdma.AUTO"), (long) NativeConnectOptions.RdmaMode.AUTO.code());
        assertEquals(c.get("rdma.ON"), (long) NativeConnectOptions.RdmaMode.ON.code());
        assertEquals(0L, c.get("order.ASC"));
        assertEquals(1L, c.get("order.DESC"));
        for (ValueType t : ValueType.values())
            assertEquals(c.get("type." + t.name()), (long) t.code(), "tsdb_type " + t);
        assertEquals((long) ai.intellistream.tsdb.QueryOptions.QOPT_APPROXIMATE, c.get("qopt.APPROXIMATE"));
    }
}
