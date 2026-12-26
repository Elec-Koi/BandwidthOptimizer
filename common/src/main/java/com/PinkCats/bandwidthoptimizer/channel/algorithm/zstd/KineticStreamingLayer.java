package com.PinkCats.bandwidthoptimizer.channel.algorithm.zstd;

import com.PinkCats.bandwidthoptimizer.channel.algorithm.TransportLayer;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;


/** Synchronously borrows input; framing/workspaces and returned bytes own their storage. */
public final class KineticStreamingLayer implements TransportLayer, AutoCloseable {

    private static final int DIRECT_BUFFER_BYTES = 64 * 1024;
    private static final int MAX_RETAINED_OUTPUT_BYTES = 256 * 1024;

    private final int compressionLevel;
    private final FrameTermination frameTermination;
    private final ZstdRuntimeBridge.Context zstdContext;
    private byte[] pendingDecodedBytes = new byte[0];
    private ByteBuffer sourceWorkspace;
    private ByteBuffer targetWorkspace;
    private final byte[] headerScratch = new byte[16];
    private byte[] ioScratch;
    private ReusableByteOut outputWorkspace;

    private static final class ReusableByteOut extends ByteArrayOutputStream {
        ReusableByteOut(int cap) { super(cap); }
        byte[] rawBuf() { return this.buf; }
        void resetBounded() {
            if (this.buf.length > MAX_RETAINED_OUTPUT_BYTES) {
                this.buf = new byte[8192];
            }
            this.count = 0;
        }
    }

    public KineticStreamingLayer(int compressionLevel) {
        this(compressionLevel, FrameTermination.END);
    }

    // The default keeps each carrier independently decodable.
    public KineticStreamingLayer(int compressionLevel, FrameTermination frameTermination) {
        this.compressionLevel = compressionLevel;
        this.frameTermination = frameTermination == null ? FrameTermination.END : frameTermination;
        this.zstdContext = ZstdRuntimeBridge.createContext(compressionLevel);
    }

    @Override
    public byte[] encode(byte[] inputBytes) {
        byte[] safeInputBytes = bytesOrEmpty(inputBytes);
        int headerLen = ChannelStreamingPacketCodec.writeFramedPacketHeader(this.headerScratch, safeInputBytes.length);
        return compressStreamingWithHeader(this.headerScratch, headerLen, safeInputBytes);
    }

    @Override
    public byte[] decode(byte[] inputBytes) {
        try {
            byte[] safeInputBytes = bytesOrEmpty(inputBytes);
            ReusableByteOut decodedOut = decompressStreamingIntoWorkspace(safeInputBytes);
            if (this.pendingDecodedBytes.length == 0) {
                // Zero-copy fast path (99.99% of calls): decode directly from outputWorkspace without intermediate arrays
                int decodedLen = decodedOut.size();
                if (decodedLen == 0) {
                    throw new IllegalStateException("Channel streaming zstd decode produced no complete packet frame");
                }
                byte[] buf = decodedOut.rawBuf();
                ChannelStreamingPacketCodec.VarIntRead lengthRead = ChannelStreamingPacketCodec.tryReadVarInt(buf, decodedLen);
                if (lengthRead == null) {
                    throw new IllegalStateException("Channel streaming zstd decode produced no complete packet frame");
                }
                int packetBatchLength = lengthRead.value();
                int packetBatchStart = lengthRead.nextIndex();
                int packetBatchEnd = packetBatchStart + packetBatchLength;
                if (packetBatchLength < 0 || packetBatchLength > ChannelStreamingPacketCodec.MAX_DECODED_PACKET_BATCH_BYTES) {
                    throw new IllegalStateException("Channel streaming packet batch length out of range: " + packetBatchLength);
                }
                if (packetBatchEnd > decodedLen) {
                    throw new IllegalStateException("Channel streaming zstd decode produced no complete packet frame");
                }
                if (packetBatchEnd < decodedLen) {
                    throw new IllegalStateException("Channel streaming frame left trailing decoded bytes: " + (decodedLen - packetBatchEnd));
                }
                return ChannelStreamingPacketCodec.decodeSinglePacketBatchSlice(buf, packetBatchStart, packetBatchEnd);
            }
            appendDecodedBytes(decodedOut.toByteArray());
            byte[] nextPacketBatch = extractNextPacketBatch();
            if (nextPacketBatch == null) {
                throw new IllegalStateException("Channel streaming zstd decode produced no complete packet frame");
            }
            rejectTrailingDecodedBytesAfterFrame();
            return ChannelStreamingPacketCodec.decodeSinglePacketBatch(nextPacketBatch);
        } catch (RuntimeException exception) {
            resetAfterDecodeFailure();
            throw exception;
        }
    }

    @Override
    public void reset() {
        this.zstdContext.reset(this.compressionLevel);
        this.pendingDecodedBytes = new byte[0];
    }

    @Override
    public void close() {
        this.pendingDecodedBytes = new byte[0];
        this.ioScratch = null;
        this.outputWorkspace = null;
        this.zstdContext.close();
    }

    // Decode failures must not poison the next carrier.
    private void resetAfterDecodeFailure() {
        reset();
    }

    // Zero-GC streaming compression: feeds framing header + payload directly into sourceWorkspace.
    private byte[] compressStreamingWithHeader(byte[] headerBytes, int headerLen, byte[] inputBytes) {
        ByteBuffer sourceBuffer = sourceWorkspace();
        ByteBuffer targetBuffer = targetWorkspace();
        ReusableByteOut output = outputWorkspace();
        int headerOffset = 0;
        int inputOffset = 0;
        clearToEmpty(sourceBuffer);

        while (headerOffset < headerLen || inputOffset < inputBytes.length || sourceBuffer.hasRemaining()) {
            if (!sourceBuffer.hasRemaining()) {
                sourceBuffer.clear();
                if (headerOffset < headerLen) {
                    int hCopy = Math.min(sourceBuffer.remaining(), headerLen - headerOffset);
                    sourceBuffer.put(headerBytes, headerOffset, hCopy);
                    headerOffset += hCopy;
                }
                if (inputOffset < inputBytes.length && sourceBuffer.hasRemaining()) {
                    int iCopy = Math.min(sourceBuffer.remaining(), inputBytes.length - inputOffset);
                    sourceBuffer.put(inputBytes, inputOffset, iCopy);
                    inputOffset += iCopy;
                }
                sourceBuffer.flip();
            }
            targetBuffer.clear();
            this.zstdContext.compressDirectByteBufferStream(
                    targetBuffer,
                    sourceBuffer,
                    ZstdRuntimeBridge.StreamDirective.CONTINUE
            );
            writeBuffer(output, targetBuffer);
        }

        clearToEmpty(sourceBuffer);
        while (true) {
            targetBuffer.clear();
            boolean flushed = this.zstdContext.compressDirectByteBufferStream(
                    targetBuffer,
                    sourceBuffer,
                    this.frameTermination == FrameTermination.FLUSH
                            ? ZstdRuntimeBridge.StreamDirective.FLUSH
                            : ZstdRuntimeBridge.StreamDirective.END
            );
            writeBuffer(output, targetBuffer);
            if (flushed) {
                break;
            }
        }

        return output.toByteArray();
    }

    // Zero-GC streaming decompression into reusable outputWorkspace.
    private ReusableByteOut decompressStreamingIntoWorkspace(byte[] inputBytes) {
        ByteBuffer sourceBuffer = sourceWorkspace();
        ByteBuffer targetBuffer = targetWorkspace();
        ReusableByteOut output = outputWorkspace();
        int inputOffset = 0;
        clearToEmpty(sourceBuffer);

        while (inputOffset < inputBytes.length || sourceBuffer.hasRemaining()) {
            if (!sourceBuffer.hasRemaining()) {
                inputOffset = refillSourceBuffer(sourceBuffer, inputBytes, inputOffset);
            }
            targetBuffer.clear();
            this.zstdContext.decompressDirectByteBufferStream(targetBuffer, sourceBuffer);
            int writtenBytes = targetBuffer.position();
            writeBuffer(output, targetBuffer);
            ensureDecodedSizeWithinLimit(output);
            while (inputOffset >= inputBytes.length
                    && !sourceBuffer.hasRemaining()
                    && writtenBytes == DIRECT_BUFFER_BYTES) {
                targetBuffer.clear();
                this.zstdContext.decompressDirectByteBufferStream(targetBuffer, sourceBuffer);
                writtenBytes = targetBuffer.position();
                if (writtenBytes == 0) {
                    break;
                }
                writeBuffer(output, targetBuffer);
                ensureDecodedSizeWithinLimit(output);
            }
        }

        return output;
    }

    private ReusableByteOut outputWorkspace() {
        if (this.outputWorkspace == null) {
            this.outputWorkspace = new ReusableByteOut(8192);
        } else {
            this.outputWorkspace.resetBounded();
        }
        return this.outputWorkspace;
    }

    private byte[] ioScratch() {
        if (this.ioScratch == null) {
            this.ioScratch = new byte[DIRECT_BUFFER_BYTES];
        }
        return this.ioScratch;
    }

    private ByteBuffer sourceWorkspace() {
        if (this.sourceWorkspace == null) {
            this.sourceWorkspace = ByteBuffer.allocateDirect(DIRECT_BUFFER_BYTES);
        }
        return this.sourceWorkspace;
    }

    private ByteBuffer targetWorkspace() {
        if (this.targetWorkspace == null) {
            this.targetWorkspace = ByteBuffer.allocateDirect(DIRECT_BUFFER_BYTES);
        }
        return this.targetWorkspace;
    }

    private static int refillSourceBuffer(ByteBuffer sourceBuffer, byte[] inputBytes, int inputOffset) {
        sourceBuffer.clear();
        int copiedBytes = Math.min(sourceBuffer.remaining(), inputBytes.length - inputOffset);
        sourceBuffer.put(inputBytes, inputOffset, copiedBytes);
        sourceBuffer.flip();
        return inputOffset + copiedBytes;
    }

    private static void clearToEmpty(ByteBuffer buffer) {
        buffer.clear();
        buffer.limit(0);
    }

    int directWorkspaceBufferCountForTesting() {
        int count = 0;
        if (this.sourceWorkspace != null) {
            count++;
        }
        if (this.targetWorkspace != null) {
            count++;
        }
        return count;
    }

    // This function appends the latest decoded clear-text bytes into the pending buffer.
    private void appendDecodedBytes(byte[] decodedBytes) {
        if (decodedBytes.length == 0) {
            return;
        }
        if (decodedBytes.length > ChannelStreamingPacketCodec.MAX_DECODED_PACKET_BATCH_BYTES
                || this.pendingDecodedBytes.length + decodedBytes.length > ChannelStreamingPacketCodec.MAX_DECODED_PACKET_BATCH_BYTES) {
            throw new IllegalStateException("Channel streaming pending decoded bytes out of range");
        }

        byte[] mergedBytes = Arrays.copyOf(this.pendingDecodedBytes, this.pendingDecodedBytes.length + decodedBytes.length);
        System.arraycopy(decodedBytes, 0, mergedBytes, this.pendingDecodedBytes.length, decodedBytes.length);
        this.pendingDecodedBytes = mergedBytes;
    }

    // This function tries to cut the next complete packet batch from the pending clear-text buffer.
    private byte[] extractNextPacketBatch() {
        if (this.pendingDecodedBytes.length == 0) {
            return null;
        }

        ChannelStreamingPacketCodec.VarIntRead lengthRead = ChannelStreamingPacketCodec.tryReadVarInt(this.pendingDecodedBytes);
        if (lengthRead == null) {
            return null;
        }

        int packetBatchLength = lengthRead.value();
        int packetBatchStart = lengthRead.nextIndex();
        int packetBatchEnd = packetBatchStart + packetBatchLength;
        if (packetBatchLength < 0 || packetBatchLength > ChannelStreamingPacketCodec.MAX_DECODED_PACKET_BATCH_BYTES) {
            throw new IllegalStateException("Channel streaming packet batch length out of range: " + packetBatchLength);
        }
        if (packetBatchEnd > this.pendingDecodedBytes.length) {
            return null;
        }

        byte[] packetBatchBytes = Arrays.copyOfRange(this.pendingDecodedBytes, packetBatchStart, packetBatchEnd);
        this.pendingDecodedBytes = Arrays.copyOfRange(this.pendingDecodedBytes, packetBatchEnd, this.pendingDecodedBytes.length);
        return packetBatchBytes;
    }

    // One transport body may deliver only one clear-text frame.
    private void rejectTrailingDecodedBytesAfterFrame() {
        int trailingBytes = this.pendingDecodedBytes.length;
        if (trailingBytes <= 0) {
            return;
        }

        this.pendingDecodedBytes = new byte[0];
        throw new IllegalStateException("Channel streaming frame left trailing decoded bytes: " + trailingBytes);
    }


    private static void ensureDecodedSizeWithinLimit(ByteArrayOutputStream output) {
        if (output.size() > ChannelStreamingPacketCodec.MAX_DECODED_PACKET_BATCH_BYTES) {
            throw new IllegalStateException("Channel streaming decoded bytes out of range: " + output.size());
        }
    }

    // This function copies the written part of a direct ByteBuffer into the reusable output workspace with zero allocation.
    private void writeBuffer(ByteArrayOutputStream output, ByteBuffer buffer) {
        int writtenBytes = buffer.position();
        if (writtenBytes <= 0) {
            return;
        }

        byte[] scratch = ioScratch();
        buffer.flip();
        buffer.get(scratch, 0, writtenBytes);
        output.write(scratch, 0, writtenBytes);
    }

    // Framing/workspaces consume borrowed input synchronously and own their output.
    private static byte[] bytesOrEmpty(byte[] sourceBytes) {
        return sourceBytes == null ? new byte[0] : sourceBytes;
    }

    public enum FrameTermination {
        END,
        FLUSH
    }
}
