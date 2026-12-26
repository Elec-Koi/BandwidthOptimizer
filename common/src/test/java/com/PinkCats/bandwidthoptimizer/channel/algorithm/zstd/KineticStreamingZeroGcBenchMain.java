package com.PinkCats.bandwidthoptimizer.channel.algorithm.zstd;

import com.sun.management.ThreadMXBean;

import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.Locale;
import java.util.Random;

/**
 * Verifies Zero-GC KineticStreamingLayer bit-exact round-trip, fault rejection,
 * and measures exact per-packet JVM heap allocation & latency across 10,000 packets.
 */
public final class KineticStreamingZeroGcBenchMain {

    public static void main(String[] args) {
        Random rng = new Random(2026);
        int count = 5000;
        byte[][] payloads = new byte[count][];
        long totalRawBytes = 0;
        for (int i = 0; i < count; i++) {
            int sz = (i % 10 == 0) ? 4096 : (128 + (i % 512));
            byte[] p = new byte[sz];
            // Realistic structured data
            for (int j = 0; j < sz; j++) p[j] = (byte) ((j & 15) == 0 ? rng.nextInt(32) : (j & 7));
            payloads[i] = p;
            totalRawBytes += sz;
        }

        // 1. Functional round-trip & fault rejection (FLUSH and END modes)
        for (KineticStreamingLayer.FrameTermination term : KineticStreamingLayer.FrameTermination.values()) {
            try (KineticStreamingLayer enc = new KineticStreamingLayer(4, term);
                 KineticStreamingLayer dec = new KineticStreamingLayer(4, term)) {
                for (int i = 0; i < 200; i++) {
                    byte[] c = enc.encode(payloads[i]);
                    byte[] d = dec.decode(c);
                    if (!Arrays.equals(payloads[i], d)) {
                        throw new AssertionError("Round-trip mismatch in " + term + " at i=" + i);
                    }
                }
                // Corrupt frame must throw and reset cleanly
                boolean threw = false;
                try {
                    dec.decode(new byte[]{1, 2, 3, 4, 5});
                } catch (RuntimeException expected) {
                    threw = true;
                }
                if (!threw) throw new AssertionError("Corrupt frame was not rejected!");
            }
        }
        System.out.println("  [PASS] KineticStreamingLayer FLUSH & END round-trip + corruption rejection");

        // 2. Warmup + Allocation & Throughput Benchmark (10,000 encode + 10,000 decode)
        ThreadMXBean tmxb = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        long tid = Thread.currentThread().threadId();

        try (KineticStreamingLayer enc = new KineticStreamingLayer(4, KineticStreamingLayer.FrameTermination.FLUSH);
             KineticStreamingLayer dec = new KineticStreamingLayer(4, KineticStreamingLayer.FrameTermination.FLUSH)) {
            byte[][] encoded = new byte[count][];
            // Warmup
            for (int i = 0; i < 1000; i++) {
                byte[] c = enc.encode(payloads[i]);
                dec.decode(c);
            }
            enc.reset();
            dec.reset();

            long allocStart = tmxb.getThreadAllocatedBytes(tid);
            long t0 = System.nanoTime();
            long totalCompBytes = 0;
            for (int i = 0; i < count; i++) {
                byte[] c = enc.encode(payloads[i]);
                encoded[i] = c;
                totalCompBytes += c.length;
            }
            long encNs = System.nanoTime() - t0;
            long encAlloc = tmxb.getThreadAllocatedBytes(tid) - allocStart;

            allocStart = tmxb.getThreadAllocatedBytes(tid);
            t0 = System.nanoTime();
            for (int i = 0; i < count; i++) {
                byte[] d = dec.decode(encoded[i]);
                if (d.length != payloads[i].length) throw new AssertionError();
            }
            long decNs = System.nanoTime() - t0;
            long decAlloc = tmxb.getThreadAllocatedBytes(tid) - allocStart;

            System.out.printf(Locale.ROOT,
                "  Zero-GC KineticStreamingLayer (%d pkts, avg raw=%.0fB, avg comp=%.0fB):%n" +
                "    Encode: %.2f us/pkt | alloc = %.1f B/pkt (overhead above output byte[] = %.1f B/pkt)%n" +
                "    Decode: %.2f us/pkt | alloc = %.1f B/pkt (overhead above output byte[] = %.1f B/pkt)%n",
                count, (double) totalRawBytes / count, (double) totalCompBytes / count,
                (double) encNs / count / 1000.0, (double) encAlloc / count, (double) (encAlloc - totalCompBytes) / count,
                (double) decNs / count / 1000.0, (double) decAlloc / count, (double) (decAlloc - totalRawBytes) / count);
        }
    }
}
