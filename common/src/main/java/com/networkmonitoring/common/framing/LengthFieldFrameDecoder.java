package com.networkmonitoring.common.framing;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

public class LengthFieldFrameDecoder {

    private final int maxFrameSize;

    // Stores bytes that have arrived but do not yet form a complete frame.
    private byte[] pendingBytes = new byte[0];

    public LengthFieldFrameDecoder() {
        this(FrameConstants.DEFAULT_MAX_FRAME_SIZE);
    }

    public LengthFieldFrameDecoder(int maxFrameSize) {

        if (maxFrameSize <= 0 ||
                maxFrameSize > Integer.MAX_VALUE - FrameConstants.HEADER_SIZE_BYTES) {
            throw new IllegalArgumentException("Invalid maximum frame size");
        }

        this.maxFrameSize = maxFrameSize;
    }

    public List<byte[]> decode(byte[] incomingBytes) {

        Objects.requireNonNull(incomingBytes, "Incoming bytes must not be null");

        return decode(incomingBytes, 0, incomingBytes.length);
    }

    public List<byte[]> decode(byte[] incomingBytes, int offset, int length) {

        Objects.requireNonNull(incomingBytes, "Incoming bytes must not be null");

        Objects.checkFromIndexSize(offset, length, incomingBytes.length);

        List<byte[]> decodedFrames = new ArrayList<>();

        if (length == 0) {
            return decodedFrames;
        }

        // Combine previously pending bytes with newly received bytes.
        long combinedLength = (long) pendingBytes.length + length;

        if (combinedLength > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Incoming data is too large");
        }

        byte[] combinedBytes = new byte[(int) combinedLength];

        System.arraycopy(
                pendingBytes, 0,
                combinedBytes, 0,
                pendingBytes.length
        );

        System.arraycopy(
                incomingBytes, offset,
                combinedBytes, pendingBytes.length,
                length
        );

        int currentOffset = 0;

        // Extract every complete frame available in the combined data.
        while (combinedBytes.length - currentOffset >= FrameConstants.HEADER_SIZE_BYTES) {

            // Read the four-byte length header.
            int frameLength = ByteBuffer
                    .wrap(combinedBytes, currentOffset, FrameConstants.HEADER_SIZE_BYTES)
                    .order(ByteOrder.BIG_ENDIAN)
                    .getInt();

            // Validate the received length.
            if (frameLength <= 0 || frameLength > maxFrameSize) {

                // Discard buffered data because the frame is invalid.
                pendingBytes = new byte[0];

                throw new IllegalArgumentException(
                        "Invalid frame length: " + frameLength
                );
            }

            long completeFrameLength =
                    (long) FrameConstants.HEADER_SIZE_BYTES + frameLength;

            // Check whether the complete message has arrived.
            if (combinedBytes.length - currentOffset < completeFrameLength) {
                break;
            }

            // Extract the JSON payload, without its four-byte header.
            int payloadStart = currentOffset + FrameConstants.HEADER_SIZE_BYTES;
            int payloadEnd = payloadStart + frameLength;

            byte[] payload = Arrays.copyOfRange(
                    combinedBytes,
                    payloadStart,
                    payloadEnd
            );

            decodedFrames.add(payload);

            // Move to the beginning of the next frame.
            currentOffset = payloadEnd;
        }

        // Preserve any incomplete frame for the next socket read.
        pendingBytes = Arrays.copyOfRange(
                combinedBytes,
                currentOffset,
                combinedBytes.length
        );

        return decodedFrames;
    }

    public void reset() {
        pendingBytes = new byte[0];
    }

    public int getPendingByteCount() {
        return pendingBytes.length;
    }
}