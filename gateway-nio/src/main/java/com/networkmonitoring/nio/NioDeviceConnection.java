 package com.networkmonitoring.nio;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.networkmonitoring.common.framing.LengthFieldFrameDecoder;
import com.networkmonitoring.common.framing.LengthFieldFrameEncoder;
import com.networkmonitoring.common.message.Message;
import com.networkmonitoring.common.protocol.JsonMessageEncoder;
import com.networkmonitoring.core.connection.DeviceConnection;

import java.io.IOException;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;

public final class NioDeviceConnection implements DeviceConnection {

    private record OutboundFrame(ByteBuffer buffer, Runnable onSent) {
    }

    private final String connectionId;
    private final String remoteAddress;
    private final SocketChannel channel;
    private final Selector selector;
    private final JsonMessageEncoder jsonEncoder;
    private final LengthFieldFrameEncoder frameEncoder;
    private final LengthFieldFrameDecoder frameDecoder;

    private final ConcurrentLinkedQueue<OutboundFrame> outboundQueue = new ConcurrentLinkedQueue<>();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicBoolean closeAfterFlush = new AtomicBoolean(false);

    private volatile SelectionKey selectionKey;
    private volatile Runnable onCloseCallback;

    public NioDeviceConnection(
            SocketChannel channel,
            Selector selector,
            JsonMessageEncoder jsonEncoder,
            LengthFieldFrameEncoder frameEncoder
    ) {
        this.channel = Objects.requireNonNull(channel, "channel must not be null");
        this.selector = Objects.requireNonNull(selector, "selector must not be null");
        this.jsonEncoder = Objects.requireNonNull(jsonEncoder, "jsonEncoder must not be null");
        this.frameEncoder = Objects.requireNonNull(frameEncoder, "frameEncoder must not be null");
        this.frameDecoder = new LengthFieldFrameDecoder();
        this.connectionId = UUID.randomUUID().toString();
        this.remoteAddress = resolveRemoteAddress(channel);
    }

    private static String resolveRemoteAddress(SocketChannel channel) {
        try {
            SocketAddress addr = channel.getRemoteAddress();
            return addr != null ? addr.toString() : "unknown";
        } catch (IOException e) {
            return "unknown";
        }
    }

    public void setSelectionKey(SelectionKey selectionKey) {
        this.selectionKey = selectionKey;
    }

    public void setOnCloseCallback(Runnable onCloseCallback) {
        this.onCloseCallback = onCloseCallback;
    }

    public SocketChannel channel() {
        return channel;
    }

    public LengthFieldFrameDecoder frameDecoder() {
        return frameDecoder;
    }

    @Override
    public String connectionId() {
        return connectionId;
    }

    @Override
    public String remoteAddress() {
        return remoteAddress;
    }

    @Override
    public boolean isOpen() {
        return !closed.get() && channel.isOpen();
    }

    @Override
    public void send(Message message, Runnable onSent) throws IOException {
        Objects.requireNonNull(message, "message must not be null");
        Runnable callback = onSent != null ? onSent : () -> {};

        if (!isOpen() || closeAfterFlush.get()) {
            throw new IOException("Connection is closed: " + connectionId);
        }

        byte[] jsonBytes;
        byte[] framedBytes;
        try {
            jsonBytes = jsonEncoder.encode(message);
            framedBytes = frameEncoder.encode(jsonBytes);
        } catch (JsonProcessingException | IllegalArgumentException e) {
            throw new IOException("Failed to encode outbound message", e);
        }
     outboundQueue.add(new OutboundFrame(ByteBuffer.wrap(framedBytes), callback));
        requestWriteInterest();
    }

    public void requestWriteInterest() {
        SelectionKey key = this.selectionKey;
        if (key != null && key.isValid() && !closed.get()) {
            int currentOps = key.interestOps();
            if ((currentOps & SelectionKey.OP_WRITE) == 0) {
                key.interestOps(currentOps | SelectionKey.OP_WRITE);
                selector.wakeup();
            }
        }
    }

    /**
     * Drains queued outbound frames on the selector thread.
     *
     * @return true if all queued frames are flushed; false if more bytes remain to be written.
     */
    public boolean flushOutbound() throws IOException {
        if (!channel.isOpen()) {
            return true;
        }

        while (true) {
            OutboundFrame current = outboundQueue.peek();
            if (current == null) {
                SelectionKey key = this.selectionKey;
                if (key != null && key.isValid()) {
                    key.interestOps(key.interestOps() & ~SelectionKey.OP_WRITE);
                }
                if (closeAfterFlush.get()) {
                    close();
                }
                return true;
            }

            ByteBuffer buf = current.buffer();
            while (buf.hasRemaining()) {
                int written = channel.write(buf);
                if (written == 0) {
                    requestWriteInterest();
                    return false;
                }
            }

            outboundQueue.poll();
            current.onSent().run();
        }
    }

    public void closeAfterFlushing() {
        if (!isOpen()) {
            return;
        }
        closeAfterFlush.set(true);
        if (outboundQueue.isEmpty()) {
            try {
                close();
            } catch (IOException ignored) {
                // Best-effort close
            }
        } else {
            requestWriteInterest();
        }
    }

    @Override
    public void close() throws IOException {
        if (!closed.compareAndSet(false, true)) {
            return;
        }

        outboundQueue.clear();
        frameDecoder.reset();

        SelectionKey key = this.selectionKey;
        if (key != null) {
            key.cancel();
        }

        try {
            if (channel.isOpen()) {
                channel.close();
            }
        } finally {
            Runnable callback = this.onCloseCallback;
            if (callback != null) {
                callback.run();
            }
        }
    }

    public void registerRead(Selector targetSelector) throws ClosedChannelException {
        SelectionKey key = channel.register(targetSelector, SelectionKey.OP_READ, this);
        this.selectionKey = key;
    }
}