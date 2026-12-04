
package com.networkmonitoring.common.framing;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class LengthFieldFramingTest {

    private final LengthFieldFrameEncoder encoder =
            new LengthFieldFrameEncoder();

    @Test
    void shouldEncodeAndDecodeCompleteFrame() {

        byte[] payload =
                "Hello TCP".getBytes(StandardCharsets.UTF_8);

        byte[] frame = encoder.encode(payload);

        LengthFieldFrameDecoder decoder =
                new LengthFieldFrameDecoder();

        List<byte[]> result = decoder.decode(frame);

        assertEquals(1, result.size());

        assertArrayEquals(payload, result.get(0));

        // Verify the four-byte length header.
        int declaredLength = ByteBuffer
                .wrap(frame, 0, 4)
                .getInt();

        assertEquals(payload.length, declaredLength);
    }

    @Test
    void shouldHandleFragmentedFrames() {

        byte[] payload =
                "Hello TCP Framing".getBytes(StandardCharsets.UTF_8);

        byte[] frame = encoder.encode(payload);

        LengthFieldFrameDecoder decoder =
                new LengthFieldFrameDecoder();

        // First two header bytes.
        assertTrue(decoder.decode(frame, 0, 2).isEmpty());

        // Remaining header bytes and three payload bytes.
        assertTrue(decoder.decode(frame, 2, 5).isEmpty());

        // Remaining payload bytes.
        List<byte[]> result = decoder.decode(
                frame,
                7,
                frame.length - 7
        );

        assertEquals(1, result.size());

        assertArrayEquals(payload, result.get(0));

        assertEquals(0, decoder.getPendingByteCount());
    }

    @Test
    void shouldHandleMultipleFramesInOneRead() {

        byte[] first = "First".getBytes(StandardCharsets.UTF_8);

        byte[] second = "Second".getBytes(StandardCharsets.UTF_8);

        byte[] firstFrame = encoder.encode(first);

        byte[] secondFrame = encoder.encode(second);

        byte[] combined = new byte[
                firstFrame.length + secondFrame.length
        ];

        System.arraycopy(
                firstFrame, 0,
                combined, 0,
                firstFrame.length
        );

        System.arraycopy(
                secondFrame, 0,
                combined, firstFrame.length,
                secondFrame.length
        );

        LengthFieldFrameDecoder decoder =
                new LengthFieldFrameDecoder();

        List<byte[]> result = decoder.decode(combined);

        assertEquals(2, result.size());

        assertArrayEquals(first, result.get(0));

        assertArrayEquals(second, result.get(1));
    }

    @Test
    void shouldRejectInvalidFrameLength() {

        LengthFieldFrameDecoder decoder =
                new LengthFieldFrameDecoder(100);

        byte[] invalidHeader = ByteBuffer
                .allocate(4)
                .putInt(101)
                .array();

        assertThrows(
                IllegalArgumentException.class,
                () -> decoder.decode(invalidHeader)
        );
    }
}
