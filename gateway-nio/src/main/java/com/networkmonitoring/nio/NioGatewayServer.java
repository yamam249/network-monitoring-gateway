package com.networkmonitoring.nio;

import com.networkmonitoring.common.framing.LengthFieldFrameEncoder;
import com.networkmonitoring.common.message.Message;
import com.networkmonitoring.common.protocol.JsonMessageDecoder;
import com.networkmonitoring.common.protocol.JsonMessageEncoder;
import com.networkmonitoring.common.protocol.MessagePayloadMapper;
import com.networkmonitoring.core.config.GatewayConfig;
import com.networkmonitoring.core.device.DeviceSession;
import com.networkmonitoring.core.handler.ExpiredCommand;
import com.networkmonitoring.core.handler.GatewayMessageHandler;
import com.networkmonitoring.core.handler.MessageHandlingResult;
import com.networkmonitoring.core.heartbeat.HeartbeatManager;
import com.networkmonitoring.core.registry.DeviceRegistry;
import com.networkmonitoring.core.stats.GatewayStats;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.CancelledKeyException;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.time.Clock;
import java.time.Instant;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public final class NioGatewayServer implements AutoCloseable {

    private static final int READ_BUFFER_SIZE = 8192;

    private final GatewayConfig config;
    private final DeviceRegistry deviceRegistry;
    private final GatewayStats stats;
    private final MessagePayloadMapper payloadMapper;
    private final Clock clock;
    private final GatewayMessageHandler messageHandler;
    private final HeartbeatManager heartbeatManager;

    private final JsonMessageEncoder jsonEncoder = new JsonMessageEncoder();
    private final JsonMessageDecoder jsonDecoder = new JsonMessageDecoder();
    private final LengthFieldFrameEncoder frameEncoder = new LengthFieldFrameEncoder();

    private final Set<NioDeviceConnection> activeConnections = ConcurrentHashMap.newKeySet();
    private final ByteBuffer readBuffer = ByteBuffer.allocate(READ_BUFFER_SIZE);
    private final AtomicBoolean running = new AtomicBoolean(false);

    private Selector selector;
    private ServerSocketChannel serverChannel;
    private Thread selectorThread;
    private ScheduledExecutorService maintenanceScheduler;

    public NioGatewayServer(
            GatewayConfig config,
            DeviceRegistry deviceRegistry,
            GatewayStats stats,
            MessagePayloadMapper payloadMapper
    ) {
        this(config, deviceRegistry, stats, payloadMapper, Clock.systemUTC());
    }

    public NioGatewayServer(
            GatewayConfig config,
            DeviceRegistry deviceRegistry,
            GatewayStats stats,
            MessagePayloadMapper payloadMapper,
            Clock clock
    ) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.deviceRegistry = Objects.requireNonNull(deviceRegistry, "deviceRegistry must not be null");
        this.stats = Objects.requireNonNull(stats, "stats must not be null");
        this.payloadMapper = Objects.requireNonNull(payloadMapper, "payloadMapper must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.messageHandler = new GatewayMessageHandler(deviceRegistry, config, stats, payloadMapper, clock);
        this.heartbeatManager = new HeartbeatManager(deviceRegistry, config);
    }

    public void start() throws IOException {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        this.selector = Selector.open();
        this.serverChannel = ServerSocketChannel.open();
        this.serverChannel.configureBlocking(false);
        this.serverChannel.bind(new InetSocketAddress(config.port()));
        this.serverChannel.register(this.selector, SelectionKey.OP_ACCEPT);

        this.selectorThread = Thread.ofPlatform()
                .name("nio-gateway-selector")
                .daemon(false)
                .start(this::runSelectorLoop);

        startMaintenanceTask();
    }

    private void runSelectorLoop() {
        try {
            while (running.get() && selector.isOpen()) {
                int readyCount = selector.select(1000L);
                if (!running.get()) {
                    break;
                }
                if (readyCount == 0) {
                    continue;
                }

                Set<SelectionKey> selectedKeys = selector.selectedKeys();
                Iterator<SelectionKey> iterator = selectedKeys.iterator();
                while (iterator.hasNext()) {
                    SelectionKey key = iterator.next();
                    iterator.remove();

                    if (!key.isValid()) {
                        continue;
                    }

                    try {
                        if (key.isValid() && key.isAcceptable()) {
                            handleAccept();
                        }
                        if (key.isValid() && key.isWritable()) {
                            handleWrite(key);
                        }
                        if (key.isValid() && key.isReadable()) {
                            handleRead(key);
                        }
                    } catch (CancelledKeyException ignored) {
                        // Key was cancelled concurrently
                    } catch (IOException e) {
                        closeConnectionFromKey(key);
                    }
                }
            }
        } catch (IOException e) {
            if (running.get()) {
                System.err.println("[NIO-GATEWAY] Selector loop error: " + e.getMessage());
            }
        } finally {
            closeAllConnections();
        }
    }

    private void handleAccept() throws IOException {
        SocketChannel clientChannel = serverChannel.accept();
        if (clientChannel == null) {
            return;
        }

        clientChannel.configureBlocking(false);
        NioDeviceConnection connection = new NioDeviceConnection(
                clientChannel,
                selector,
                jsonEncoder,
                frameEncoder
        );
        connection.setOnCloseCallback(() -> {
            activeConnections.remove(connection);
            messageHandler.onConnectionClosed(connection);
        });

        activeConnections.add(connection);
        connection.registerRead(selector);
        messageHandler.onConnectionAccepted(connection);
    }

    private void handleWrite(SelectionKey key) throws IOException {
        if (!key.isValid()) {
            return;
        }
        NioDeviceConnection connection = (NioDeviceConnection) key.attachment();
        if (connection == null || !connection.isOpen()) {
            return;
        }
        connection.flushOutbound();
    }

    private void handleRead(SelectionKey key) throws IOException {
        if (!key.isValid()) {
            return;
        }
        NioDeviceConnection connection = (NioDeviceConnection) key.attachment();
        if (connection == null || !connection.isOpen()) {
            return;
        }

        SocketChannel channel = connection.channel();
        readBuffer.clear();

        int bytesRead;
        try {
            bytesRead = channel.read(readBuffer);
        } catch (IOException e) {
            connection.close();
            return;
        }

        if (bytesRead == -1) {
            connection.close();
            return;
        }

        if (bytesRead == 0) {
            return;
        }
         readBuffer.flip();
        byte[] chunk = new byte[readBuffer.remaining()];
        readBuffer.get(chunk);

        List<byte[]> frames;
        try {
            frames = connection.frameDecoder().decode(chunk);
        } catch (IllegalArgumentException e) {
            messageHandler.recordProtocolError();
            connection.close();
            return;
        }

        for (byte[] frameBytes : frames) {
            Message message;
            try {
                message = jsonDecoder.decode(frameBytes);
            } catch (IOException | IllegalArgumentException e) {
                messageHandler.recordProtocolError();
                connection.close();
                return;
            }

            MessageHandlingResult result = messageHandler.handle(message, connection);
            if (result == MessageHandlingResult.CLOSE_CONNECTION) {
                connection.closeAfterFlushing();
                return;
            }
        }
    }

    private void closeConnectionFromKey(SelectionKey key) {
        Object attachment = key.attachment();
        if (attachment instanceof NioDeviceConnection connection) {
            try {
                connection.close();
            } catch (IOException ignored) {
                // Best-effort close
            }
        } else {
            key.cancel();
        }
    }

    private void startMaintenanceTask() {
        this.maintenanceScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "nio-gateway-maintenance");
            t.setDaemon(true);
            return t;
        });

        long periodMs = Math.max(250L, Math.min(config.heartbeatIntervalMillis(), 2000L));
        this.maintenanceScheduler.scheduleAtFixedRate(() -> {
            if (!running.get()) {
                return;
            }
            try {
                Instant now = clock.instant();
                List<DeviceSession> inactive = heartbeatManager.markInactiveDevices(now);
                for (DeviceSession session : inactive) {
                    if (session.connection() instanceof NioDeviceConnection nioConn) {
                        nioConn.close();
                    } else {
                        session.connection().close();
                    }
                }

                List<ExpiredCommand> expiredCommands = messageHandler.expirePendingCommands(now);
                if (!expiredCommands.isEmpty()) {
                    System.out.println("[NIO-GATEWAY] Expired commands count: " + expiredCommands.size());
                }
            } catch (Exception e) {
                System.err.println("[NIO-GATEWAY] Maintenance error: " + e.getMessage());
            }
        }, periodMs, periodMs, TimeUnit.MILLISECONDS);
    }

    private void closeAllConnections() {
        for (NioDeviceConnection connection : activeConnections) {
            try {
                connection.close();
            } catch (IOException ignored) {
                // Best-effort close
            }
        }
        activeConnections.clear();
    }

    public GatewayMessageHandler messageHandler() {
        return messageHandler;
    }

    public GatewayStats stats() {
        return stats;
    }

    public DeviceRegistry deviceRegistry() {
        return deviceRegistry;
    }

    @Override
    public void close() {
        if (!running.compareAndSet(true, false)) {
            return;
        }

        if (maintenanceScheduler != null) {
            maintenanceScheduler.shutdownNow();
        }

        if (selector != null) {
            selector.wakeup();
        }

        if (serverChannel != null) {
            try {
                serverChannel.close();
            } catch (IOException ignored) {
                // Best-effort close
            }
        }

        closeAllConnections();

        if (selector != null && selector.isOpen()) {
            try {
                selector.close();
            } catch (IOException ignored) {
                // Best-effort close
            }
        }
    }
}