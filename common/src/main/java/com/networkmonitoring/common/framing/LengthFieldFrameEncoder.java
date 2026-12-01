package com.networkmonitoring.common.framing;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Objects;

public class LengthFieldFrameEncoder {

    private final int maxFrameSize;

    public LengthFieldFrameEncoder() {
        this(FrameConstants.DEFAULT_MAX_FRAME_SIZE);
    }

    public LengthFieldFrameEncoder(int maxFrameSize) {

        if (maxFrameSize <= 0 ||
                maxFrameSize > Integer.MAX_VALUE - FrameConstants.HEADER_SIZE_BYTES) {
            throw new IllegalArgumentException("Invalid maximum frame size");
        }

        this.maxFrameSize = maxFrameSize;
    }

    public byte[] encode(byte[] messageBytes) {

        Objects.requireNonNull(messageBytes, "Message bytes must not be null");

        if (messageBytes.length == 0) {
            throw new IllegalArgumentException("Message must not be empty");
        }

        if (messageBytes.length > maxFrameSize) {
            throw new IllegalArgumentException(
                    "Message exceeds maximum frame size of " + maxFrameSize + " bytes"
            );
        }

        ByteBuffer frameBuffer = ByteBuffer
                .allocate(FrameConstants.HEADER_SIZE_BYTES + messageBytes.length)
                .order(ByteOrder.BIG_ENDIAN);

        // Write the length header.
        frameBuffer.putInt(messageBytes.length);

        // Write the actual JSON message.
        frameBuffer.put(messageBytes);

        return frameBuffer.array();
    }
}