
package com.networkmonitoring.core.connection;

import com.networkmonitoring.common.message.Message;

import java.io.IOException;

public interface DeviceConnection {

    /**
     * Unique identifier for this TCP connection.
     */
    String connectionId();

    String remoteAddress();

    boolean isOpen();

    /**
     * Sends or queues a message.
     *
     * The callback must execute exactly once after the complete
     * framed message has been written.
     *
     * Blocking implementations invoke it after the socket write.
     * NIO invokes it after the outbound ByteBuffer has been drained.
     */
    void send(Message message, Runnable onSent) throws IOException;

    /**
     * Convenience overload for sending without a completion callback.
     */
    default void send(Message message) throws IOException {
        send(message, () -> {});
    }

    void close() throws IOException;
}
