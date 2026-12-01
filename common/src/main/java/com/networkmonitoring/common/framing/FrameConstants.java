package com.networkmonitoring.common.framing;

public final class FrameConstants {

    public static final int HEADER_SIZE_BYTES = Integer.BYTES;

    public static final int DEFAULT_MAX_FRAME_SIZE = 1024 * 1024;

    private FrameConstants() {
        // Prevent creating instances of this constants class.
    }
}