
package com.networkmonitoring.platformthreads.connection;

import com.networkmonitoring.common.message.Message;
import com.networkmonitoring.common.protocol.JsonMessageEncoder;
import com.networkmonitoring.common.framing.LengthFieldFrameEncoder;

import com.networkmonitoring.core.connection.DeviceConnection;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

import java.net.Socket;

import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

public final class PlatformDeviceConnection
        implements DeviceConnection {

    private final String connectionId;

    private final Socket socket;

    private final InputStream inputStream;
    private final OutputStream outputStream;

    private final JsonMessageEncoder jsonEncoder;
    private final LengthFieldFrameEncoder frameEncoder;

    private final Object writeLock = new Object();

    private final AtomicBoolean closed = new AtomicBoolean(false);

    public PlatformDeviceConnection(Socket socket) throws IOException {

        this.socket = Objects.requireNonNull(socket);

        this.connectionId = UUID.randomUUID().toString();

        this.socket.setTcpNoDelay(true);
        this.socket.setKeepAlive(true);

        this.inputStream = socket.getInputStream();
        this.outputStream = socket.getOutputStream();

        this.jsonEncoder = new JsonMessageEncoder();
        this.frameEncoder = new LengthFieldFrameEncoder();
    }

    @Override
    public String connectionId() {
        return connectionId;
    }

    @Override
    public String remoteAddress() {

        return String.valueOf(
                socket.getRemoteSocketAddress()
        );
    }

    @Override
    public boolean isOpen() {

        return !closed.get()
                && socket.isConnected()
                && !socket.isClosed()
                && !socket.isInputShutdown()
                && !socket.isOutputShutdown();
    }

    /**
     * Provides the blocking input stream to the connection task.
     *
     * There should be only one reader for this connection.
     */
    public InputStream inputStream() {
        return inputStream;
    }

    /**
     * Converts a Message into framed JSON and sends it.
     *
     * Concurrent writers are synchronized so two messages
     * cannot interleave their frame bytes.
     */
    @Override
    public void send(
            Message message,
            Runnable onSent
    ) throws IOException {

        Objects.requireNonNull(message, "Message must not be null");
        Objects.requireNonNull(onSent, "Send callback must not be null");

        // Convert Java Message -> JSON bytes -> framed bytes.
        byte[] jsonBytes = jsonEncoder.encode(message);

        byte[] frame = frameEncoder.encode(jsonBytes);

        synchronized (writeLock) {

            if (!isOpen()) {
                throw new IOException(
                        "Cannot send through a closed connection"
                );
            }

            outputStream.write(frame);

            outputStream.flush();

            // The complete frame has been written successfully.
            onSent.run();
        }
    }

    /**
     * Closes the underlying socket exactly once.
     */
    @Override
    public void close() throws IOException {

        synchronized (writeLock) {

            if (closed.compareAndSet(false, true)) {
                socket.close();
            }
        }
    }
}
