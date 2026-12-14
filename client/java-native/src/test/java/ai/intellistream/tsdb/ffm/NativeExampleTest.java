// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.ffm;

import ai.intellistream.tsdb.Points;
import ai.intellistream.tsdb.ffm.example.NativeExample;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs {@link NativeExample} against {@code build/tsdbd} with authentication enabled and verifies both its stdout
 * output and the resulting stored state ({@code UNIQUE_TS} overwrite and persistent counter total).
 */
class NativeExampleTest {
    @TempDir
    Path tmp;

    @Test
    void nativeExampleRunsAndPersistsExpectedData() throws Exception {
        Path tsdbd = Paths.get(System.getProperty("tsdbd", "../../build/tsdbd"));
        Path tsdbCli = Paths.get(System.getProperty("tsdb.cli", "../../build/tsdb"));
        Assumptions.assumeTrue(Files.isExecutable(tsdbd), tsdbd + " is missing: run make first");
        Assumptions.assumeTrue(Files.isExecutable(tsdbCli), tsdbCli + " is missing: run make first");

        Path dbDir = tmp.resolve("db");
        Files.createDirectories(dbDir);
        Path pwFile = tmp.resolve("password");
        Files.writeString(pwFile, "try-out-password-17\n", StandardCharsets.UTF_8);

        Process addUser = new ProcessBuilder(
                tsdbCli.toString(), dbDir.toString(),
                "user", "add", "admin", "--superuser", "--password-file", pwFile.toString())
                .redirectErrorStream(true)
                .start();
        String addOut = new String(addUser.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, addUser.waitFor(), "user add failed: " + addOut);

        Path portFile = tmp.resolve("tsdbd.port");
        Path logFile = tmp.resolve("tsdbd.log");
        List<String> cmd = new ArrayList<>(List.of(
                tsdbd.toString(),
                "--dir", dbDir.toString(),
                "--io", "epoll",
                "--port", "0",
                "--port-file", portFile.toString(),
                "--no-fsync",
                "--workers", "2",
                "--exit-with-parent=" + ProcessHandle.current().pid()));
        Process srv = new ProcessBuilder(cmd)
                .redirectErrorStream(true)
                .redirectOutput(logFile.toFile())
                .start();
        try {
            int port = -1;
            for (int i = 0; i < 1500 && srv.isAlive() && port < 0; i++) {
                if (Files.exists(portFile)) {
                    String content = Files.readString(portFile, StandardCharsets.UTF_8).trim();
                    if (!content.isEmpty()) {
                        String[] parts = content.split("\\s+");
                        assertEquals(srv.pid(), Long.parseLong(parts[1]), "port file pid mismatch");
                        port = Integer.parseInt(parts[0]);
                    }
                } else {
                    Thread.sleep(20);
                }
            }
            assertTrue(srv.isAlive() && port > 0, () -> "tsdbd did not start: " + readLog(logFile));

            PrintStream origOut = System.out;
            Locale origLocale = Locale.getDefault();
            ByteArrayOutputStream buf = new ByteArrayOutputStream();
            String stdout;
            try (PrintStream ps = new PrintStream(buf, true, StandardCharsets.UTF_8)) {
                Locale.setDefault(Locale.ROOT);
                System.setOut(ps);
                NativeExample.main(new String[] {"127.0.0.1", Integer.toString(port), "admin", pwFile.toString()});
            } finally {
                System.setOut(origOut);
                Locale.setDefault(origLocale);
            }
            stdout = buf.toString(StandardCharsets.UTF_8);

            assertTrue(stdout.contains("Connected over tcp (protocol v"), "stdout:\n" + stdout);
            assertTrue(stdout.contains("setpoint unique=true, api.requests total=15"), "stdout:\n" + stdout);
            assertTrue(stdout.contains("raw 2026-06-01T23:59:00Z 45.9"), "stdout:\n" + stdout);
            assertTrue(stdout.contains("6h  2026-06-01T00:00:00Z count=360 avg=42.95 min=40.0 max=45.9"),
                    "stdout:\n" + stdout);
            assertTrue(stdout.contains("day 2026-05-31T22:00:00Z count=1320"), "stdout:\n" + stdout);
            assertTrue(stdout.contains("day 2026-06-01T22:00:00Z count=120"), "stdout:\n" + stdout);
            assertTrue(stdout.contains("latest 2026-06-01T23:59:00Z 45.9"), "stdout:\n" + stdout);

            // Verify UNIQUE_TS overwrite semantics and counter total directly against the server.
            NativeConnectOptions opts = NativeConnectOptions.defaults().user("admin").passwordFile(pwFile);
            try (NativeTsdbClient check = NativeTsdbClient.connect("127.0.0.1", port, opts)) {
                long startMs = Instant.parse("2026-06-01T00:00:00Z").toEpochMilli();
                long sp = check.series("pump7.setpoint", false);
                Points pts = check.queryPoints(sp, startMs, startMs + 60_000L);
                assertEquals(1, pts.size(), "UNIQUE_TS must overwrite earlier value at same timestamp");
                assertEquals(45.0f, pts.value(0));

                long reqs = check.series("api.requests", false);
                assertEquals(15L, check.counterTotal(reqs, startMs, startMs + 120_000L));
            }
        } finally {
            srv.destroy();
            if (!srv.waitFor(5, TimeUnit.SECONDS))
                srv.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
        }
    }

    private static String readLog(Path log) {
        try {
            return Files.exists(log) ? Files.readString(log, StandardCharsets.UTF_8) : "(no log)";
        } catch (IOException e) {
            return e.toString();
        }
    }
}
