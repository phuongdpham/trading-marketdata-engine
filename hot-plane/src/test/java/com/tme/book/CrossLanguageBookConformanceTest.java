package com.tme.book;

import com.tme.config.AeronChannels;
import com.tme.config.DriverConfig;
import com.tme.config.IdleStrategies;
import com.tme.feed.FeedHandlerAgent;
import com.tme.sim.ExchangeSimAgent;
import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.Subscription;
import io.aeron.driver.MediaDriver;
import org.agrona.concurrent.AgentRunner;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Multi-process cross-language conformance test: Java ExchangeSim -> Java FeedHandler -> Aeron IPC ->
 * Java BookBuilderAgent AND separate Rust `tme_book_builder` OS process on the exact same AERON_DIR.
 * Asserts bit-exact 64-bit depthHash and fullHash equality across 100,000 L3 ITCH events.
 */
@Tag("rust-conformance")
class CrossLanguageBookConformanceTest {

    private static final int SYMBOLS = 16;
    private static final long TOTAL_EVENTS = 100_000L;
    private static final Pattern DONE_PATTERN = Pattern.compile(
        "DONE processed=(\\d+) bookSeq=(\\d+) lastSeq=(\\d+) activeOrders=(\\d+) .* depthHash=([0-9a-f]{16}) fullHash=([0-9a-f]{16})");

    @Test
    void javaAndRustSeparateProcessBookBuildersProduceBitExactHashes(@TempDir final Path tempDir) throws Exception {
        final Path rustBin = Path.of("../hot-plane-rust/target/release/tme_book_builder").toAbsolutePath().normalize();
        assertTrue(Files.isExecutable(rustBin), "Build Rust binary first: " + rustBin);

        final DriverConfig envCfg = DriverConfig.fromEnvironment();
        final boolean embedded = envCfg.embeddedDriver();
        final String aeronDir = embedded ? tempDir.resolve("aeron-xlang").toString() : envCfg.aeronDir();
        final DriverConfig config = new DriverConfig(aeronDir, embedded, false);

        final MediaDriver driver = embedded ? MediaDriver.launch(config.newMediaDriverContext(true)) : null;
        Process rustProc = null;
        try {
            // Launch Rust BookBuilder as a completely separate OS process attached to the same AERON_DIR.
            final ProcessBuilder pb = new ProcessBuilder(
                rustBin.toString(),
                "--in-channel", AeronChannels.L3_IPC_CHANNEL,
                "--in-stream", String.valueOf(AeronChannels.L3_IPC_STREAM_ID),
                "--symbols", String.valueOf(SYMBOLS),
                "--max-orders", "65536",
                "--expected-events", String.valueOf(TOTAL_EVENTS),
                "--timeout-secs", "25");
            pb.environment().put("AERON_DIR", aeronDir);
            pb.redirectErrorStream(true);
            rustProc = pb.start();

            final BufferedReader rustOut = new BufferedReader(new InputStreamReader(rustProc.getInputStream()));
            final String readyLine = rustOut.readLine();
            assertTrue(readyLine != null && readyLine.startsWith("READY "), "Rust process failed to start: " + readyLine);

            try (Aeron aeron = Aeron.connect(config.newAeronContext());
                 ExclusivePublication ipcPub = aeron.addExclusivePublication(
                     AeronChannels.L3_IPC_CHANNEL, AeronChannels.L3_IPC_STREAM_ID);
                 Subscription javaSub = aeron.addSubscription(
                     AeronChannels.L3_IPC_CHANNEL, AeronChannels.L3_IPC_STREAM_ID)) {

                final long connectDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                while ((!ipcPub.isConnected() || !javaSub.isConnected()) && System.nanoTime() < connectDeadline) {
                    Thread.sleep(5L);
                }
                assertTrue(ipcPub.isConnected() && javaSub.isConnected(), "IPC pub/sub did not connect");

                final InetSocketAddress nakAddr = new InetSocketAddress(AeronChannels.MOLD_UDP_HOST, 30201);
                final BookBuilderAgent javaBook = BookBuilderAgent.directSubscription(javaSub, null, SYMBOLS, 65_536);
                final FeedHandlerAgent feedHandler = new FeedHandlerAgent(
                    new InetSocketAddress(AeronChannels.MOLD_UDP_HOST, 0),
                    null,
                    nakAddr,
                    null,
                    ipcPub,
                    null);
                final ExchangeSimAgent sim = new ExchangeSimAgent(
                    new InetSocketAddress(AeronChannels.MOLD_UDP_HOST, 0),
                    feedHandler.localAddress(),
                    nakAddr,
                    null,
                    TOTAL_EVENTS,
                    10,
                    SYMBOLS,
                    1_000L,
                    ExchangeSimAgent.FaultConfig.NONE,
                    true);
                feedHandler.connectSender(sim.localAddress());

                try (AgentRunner bookRunner = new AgentRunner(IdleStrategies.backoff(), Throwable::printStackTrace, null, javaBook);
                     AgentRunner feedRunner = new AgentRunner(IdleStrategies.backoff(), Throwable::printStackTrace, null, feedHandler);
                     AgentRunner simRunner = new AgentRunner(IdleStrategies.backoff(), Throwable::printStackTrace, null, sim)) {
                    AgentRunner.startOnThread(bookRunner);
                    AgentRunner.startOnThread(feedRunner);
                    AgentRunner.startOnThread(simRunner);

                    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(25L);
                    while (javaBook.processedEvents() < TOTAL_EVENTS && System.nanoTime() < deadline) {
                        Thread.sleep(5L);
                    }
                    assertEquals(TOTAL_EVENTS, javaBook.processedEvents(), "Java BookBuilder did not finish");
                }

                assertTrue(rustProc.waitFor(25L, TimeUnit.SECONDS), "Rust BookBuilder timed out");
                final String doneLine = rustOut.readLine();
                assertEquals(0, rustProc.exitValue(), "Rust BookBuilder exited non-zero: " + doneLine);
                assertTrue(doneLine != null, "Missing Rust DONE output");

                final Matcher m = DONE_PATTERN.matcher(doneLine);
                assertTrue(m.find(), "Unexpected Rust output: " + doneLine);

                final long rustProcessed = Long.parseLong(m.group(1));
                final long rustBookSeq = Long.parseLong(m.group(2));
                final int rustActiveOrders = Integer.parseInt(m.group(4));
                final String rustDepthHash = m.group(5);
                final String rustFullHash = m.group(6);

                final String javaDepthHash = String.format("%016x", javaBook.computeDepthHash());
                final String javaFullHash = String.format("%016x", javaBook.computeFullHash());

                System.out.printf(
                    "[CrossLangConformance] driver=%s events=%d activeOrders=(java=%d,rust=%d) bookSeq=(java=%d,rust=%d) "
                        + "depthHash=(java=%s,rust=%s) fullHash=(java=%s,rust=%s)%n",
                    embedded ? "java-embedded" : "c-aeronmd",
                    TOTAL_EVENTS,
                    javaBook.activeOrderCount(),
                    rustActiveOrders,
                    javaBook.bookSeqNum(),
                    rustBookSeq,
                    javaDepthHash,
                    rustDepthHash,
                    javaFullHash,
                    rustFullHash);

                assertEquals(TOTAL_EVENTS, rustProcessed);
                assertEquals(javaBook.bookSeqNum(), rustBookSeq);
                assertEquals(javaBook.activeOrderCount(), rustActiveOrders);
                assertEquals(javaDepthHash, rustDepthHash, "64-bit L2 depthHash diverged between Java and Rust");
                assertEquals(javaFullHash, rustFullHash, "64-bit fullHash (depth+trades+vol5m) diverged between Java and Rust");
            }
        } finally {
            if (rustProc != null && rustProc.isAlive()) {
                rustProc.destroyForcibly();
            }
            if (driver != null) {
                driver.close();
            }
        }
    }

    @Test
    void rustFeedHandlerAndRustBookBuilderSeparateProcessesRecoverGapsAndMatchExchangeHash(
        @TempDir final Path tempDir) throws Exception {
        final Path rustFeedBin = Path.of("../hot-plane-rust/target/release/tme_feed_handler").toAbsolutePath().normalize();
        final Path rustBookBin = Path.of("../hot-plane-rust/target/release/tme_book_builder").toAbsolutePath().normalize();
        assertTrue(Files.isExecutable(rustFeedBin), "Build Rust binary first: " + rustFeedBin);
        assertTrue(Files.isExecutable(rustBookBin), "Build Rust binary first: " + rustBookBin);

        final DriverConfig envCfg = DriverConfig.fromEnvironment();
        final boolean embedded = envCfg.embeddedDriver();
        final String aeronDir = embedded ? tempDir.resolve("aeron-xlang-pipe").toString() : envCfg.aeronDir();
        final DriverConfig config = new DriverConfig(aeronDir, embedded, false);

        final long events = 10_000L;
        final int streamId = 1011;
        final InetSocketAddress nakAddr = new InetSocketAddress(AeronChannels.MOLD_UDP_HOST, 30211);
        final InetSocketAddress feedBindAddr = new InetSocketAddress(AeronChannels.MOLD_UDP_HOST, 30210);

        final MediaDriver driver = embedded ? MediaDriver.launch(config.newMediaDriverContext(true)) : null;
        Process bookProc = null;
        Process feedProc = null;
        try {
            // Process 1: Rust BookBuilder subscribing to stream 1011 on aeronmd
            final ProcessBuilder bookPb = new ProcessBuilder(
                rustBookBin.toString(),
                "--in-channel", AeronChannels.L3_IPC_CHANNEL,
                "--in-stream", String.valueOf(streamId),
                "--symbols", String.valueOf(SYMBOLS),
                "--max-orders", "65536",
                "--expected-events", String.valueOf(events),
                "--timeout-secs", "20");
            bookPb.environment().put("AERON_DIR", aeronDir);
            bookPb.redirectErrorStream(true);
            bookProc = bookPb.start();
            final BufferedReader bookOut = new BufferedReader(new InputStreamReader(bookProc.getInputStream()));
            final String bookReady = bookOut.readLine();
            assertTrue(bookReady != null && bookReady.startsWith("READY "), "Rust BookBuilder failed: " + bookReady);

            // Process 2: Rust FeedHandler reading MoldUDP64 + sending unicast NAKs -> Aeron stream 1011
            final ProcessBuilder feedPb = new ProcessBuilder(
                rustFeedBin.toString(),
                "--bind", feedBindAddr.getHostString() + ":" + feedBindAddr.getPort(),
                "--nak-addr", nakAddr.getHostString() + ":" + nakAddr.getPort(),
                "--out-channel", AeronChannels.L3_IPC_CHANNEL,
                "--out-stream", String.valueOf(streamId),
                "--expected-events", String.valueOf(events),
                "--timeout-secs", "20");
            feedPb.environment().put("AERON_DIR", aeronDir);
            feedPb.redirectErrorStream(true);
            feedProc = feedPb.start();
            final BufferedReader feedOut = new BufferedReader(new InputStreamReader(feedProc.getInputStream()));
            final String feedReady = feedOut.readLine();
            assertTrue(feedReady != null && feedReady.startsWith("READY "), "Rust FeedHandler failed: " + feedReady);

            // Process 3 (this JVM): Java ExchangeSimAgent injecting 5 drops + 3 reorders
            final ExchangeSimAgent.FaultConfig faults = new ExchangeSimAgent.FaultConfig(
                new long[]{100L, 450L, 1200L, 3500L, 7800L},
                -1L,
                -1L,
                new long[]{250L, 900L, 5000L},
                3);
            final ExchangeSimAgent sim = new ExchangeSimAgent(
                new InetSocketAddress(AeronChannels.MOLD_UDP_HOST, 0),
                feedBindAddr,
                nakAddr,
                null,
                events,
                1,
                SYMBOLS,
                20_000L,
                faults,
                true);

            try (AgentRunner simRunner = new AgentRunner(IdleStrategies.backoff(), Throwable::printStackTrace, null, sim)) {
                AgentRunner.startOnThread(simRunner);
                assertTrue(feedProc.waitFor(20L, TimeUnit.SECONDS), "Rust FeedHandler timed out");
                assertTrue(bookProc.waitFor(20L, TimeUnit.SECONDS), "Rust BookBuilder timed out");
            }

            final String feedDone = feedOut.readLine();
            final String bookDone = bookOut.readLine();
            assertEquals(0, feedProc.exitValue(), "Rust FeedHandler failed: " + feedDone);
            assertEquals(0, bookProc.exitValue(), "Rust BookBuilder failed: " + bookDone);

            final Matcher m = DONE_PATTERN.matcher(bookDone != null ? bookDone : "");
            assertTrue(m.find(), "Unexpected Rust BookBuilder output: " + bookDone);

            final String refDepthHash = String.format("%016x", sim.referenceDepthHash());
            final String refFullHash = String.format("%016x", sim.referenceFullHash());
            final String rustDepthHash = m.group(5);
            final String rustFullHash = m.group(6);

            System.out.printf(
                "[RustMultiProcessPipeline] driver=%s events=%d naksServed=%d feed=(%s) "
                    + "depthHash=(exch=%s,rust=%s) fullHash=(exch=%s,rust=%s)%n",
                embedded ? "java-embedded" : "c-aeronmd",
                events,
                sim.nakRequestsServed(),
                feedDone,
                refDepthHash,
                rustDepthHash,
                refFullHash,
                rustFullHash);

            assertTrue(sim.nakRequestsServed() >= 5, "Expected >=5 unicast NAKs served by Java ExchangeSim");
            assertEquals(refDepthHash, rustDepthHash, "Rust multi-process depthHash diverged from Java ExchangeSim");
            assertEquals(refFullHash, rustFullHash, "Rust multi-process fullHash diverged from Java ExchangeSim");
        } finally {
            if (feedProc != null && feedProc.isAlive()) {
                feedProc.destroyForcibly();
            }
            if (bookProc != null && bookProc.isAlive()) {
                bookProc.destroyForcibly();
            }
            if (driver != null) {
                driver.close();
            }
        }
    }
}
