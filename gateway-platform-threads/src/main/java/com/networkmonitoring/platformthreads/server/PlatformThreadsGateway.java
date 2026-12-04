
package com.networkmonitoring.platformthreads.server;

import com.networkmonitoring.common.message.Message;
import com.networkmonitoring.common.protocol.JsonMessageDecoder;
import com.networkmonitoring.common.framing.LengthFieldFrameDecoder;

import com.networkmonitoring.core.config.GatewayConfig;
import com.networkmonitoring.core.device.DeviceSession;
import com.networkmonitoring.core.handler.ExpiredCommand;
import com.networkmonitoring.core.handler.GatewayMessageHandler;
import com.networkmonitoring.core.handler.MessageHandlingResult;
import com.networkmonitoring.core.heartbeat.HeartbeatManager;
import com.networkmonitoring.core.registry.DeviceRegistry;
import com.networkmonitoring.core.stats.GatewayStats;
import com.networkmonitoring.core.stats.GatewayStatsSnapshot;

import com.networkmonitoring.platformthreads.connection.PlatformDeviceConnection;

import java.io.IOException;
import java.io.InputStream;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;

import java.time.Duration;
import java.time.Instant;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import java.util.logging.Level;
import java.util.logging.Logger;

public final class PlatformThreadsGateway implements AutoCloseable {

    private static final Logger LOGGER = Logger.getLogger(PlatformThreadsGateway.class.getName());

    private static final int READ_BUFFER_SIZE = 8192;

    private static final int DEFAULT_MAX_CONNECTIONS = 200;

    private final GatewayConfig config;

    private final DeviceRegistry deviceRegistry;

    private final GatewayStats stats;

    private final HeartbeatManager heartbeatManager;

    private final GatewayMessageHandler messageHandler;

    private final JsonMessageDecoder jsonDecoder;

    /*
     * One platform thread per client task.
     */
    private final ExecutorService clientExecutor;

    /*
     * Separate platform thread for periodic maintenance.
     */
    private final ScheduledExecutorService maintenanceExecutor;

    /*
     * Limits the number of simultaneous client connections.
     */
    private final Semaphore connectionPermits;

    /*
     * All currently managed connections.
     */
    private final ConcurrentMap<String, PlatformDeviceConnection> connections = new ConcurrentHashMap<>();

    /*
     * Tracks which connections acquired a concurrency permit.
     */
    private final java.util.Set<String> admittedConnections = ConcurrentHashMap.newKeySet();

    private final AtomicBoolean running = new AtomicBoolean(false);

    private final AtomicBoolean closed = new AtomicBoolean(false);

    private volatile ServerSocket serverSocket;

    public PlatformThreadsGateway(GatewayConfig config) {

        this(config, DEFAULT_MAX_CONNECTIONS);
    }

    public PlatformThreadsGateway(
            GatewayConfig config,
            int maxConnections) {

        this.config = Objects.requireNonNull(config);

        if (maxConnections <= 0) {
            throw new IllegalArgumentException(
                    "Maximum connections must be positive");
        }

        this.connectionPermits = new Semaphore(maxConnections);

        this.deviceRegistry = new DeviceRegistry();

        this.stats = new GatewayStats();

        this.heartbeatManager = new HeartbeatManager(
                deviceRegistry,
                config);

        this.messageHandler = new GatewayMessageHandler(
                deviceRegistry,
                config,
                stats,
                new com.networkmonitoring.common.protocol.MessagePayloadMapper());

        this.jsonDecoder = new JsonMessageDecoder();

        // Explicitly creates platform threads, not virtual threads.
        this.clientExecutor = Executors.newThreadPerTaskExecutor(
                Thread.ofPlatform()
                        .name("platform-gateway-client-", 0)
                        .factory());

        this.maintenanceExecutor = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform()
                        .name("platform-gateway-maintenance-", 0)
                        .factory());
    }

    /**
     * Starts the blocking TCP server.
     *
     * This method keeps running until close() is called.
     */
    public void start() throws IOException {

        if (closed.get()) {
            throw new IllegalStateException(
                    "Gateway has already been closed");
        }

        if (!running.compareAndSet(false, true)) {
            throw new IllegalStateException(
                    "Gateway is already running");
        }

        ServerSocket listener = new ServerSocket();

        try {

            listener.setReuseAddress(true);

            listener.bind(
                    new InetSocketAddress(config.port()));

            serverSocket = listener;

            LOGGER.info(
                    "Platform Threads Gateway listening on port "
                            + listener.getLocalPort());

            startMaintenance();

            startManagementConsole();

            while (running.get()) {

                try {

                    Socket socket = listener.accept();

                    acceptConnection(socket);

                } catch (SocketException exception) {

                    // Closing the ServerSocket interrupts accept().
                    if (!running.get()) {
                        break;
                    }

                    throw exception;
                }
            }

        } finally {

            running.set(false);

            if (!listener.isClosed()) {
                listener.close();
            }

            serverSocket = null;
        }
    }

    /**
     * Accepts and prepares one TCP connection.
     */
    private void acceptConnection(Socket socket) {

        PlatformDeviceConnection connection = null;

        try {

            connection = new PlatformDeviceConnection(socket);

            String connectionId = connection.connectionId();

            connections.put(connectionId, connection);

            // Count every successfully accepted TCP connection.
            messageHandler.onConnectionAccepted(connection);

            /*
             * Reject the connection if the configured capacity
             * has already been reached.
             */
            if (!connectionPermits.tryAcquire()) {

                LOGGER.warning(
                        "Connection limit reached. Rejecting "
                                + connection.remoteAddress());

                closeManagedConnection(connection);

                return;
            }

            admittedConnections.add(connectionId);

            PlatformDeviceConnection acceptedConnection = connection;

            clientExecutor.execute(
                    () -> handleClient(acceptedConnection));

            LOGGER.info(
                    "Accepted connection from "
                            + connection.remoteAddress());

        } catch (IOException | RejectedExecutionException exception) {

            LOGGER.log(
                    Level.WARNING,
                    "Unable to start client connection",
                    exception);

            if (connection != null) {
                closeManagedConnection(connection);
            } else {
                try {
                    socket.close();
                } catch (IOException ignored) {
                    // Nothing else to clean up.
                }
            }
        }
    }

    /**
     * One task handles the complete lifecycle of one client socket.
     *
     * Each task has its own frame decoder because incoming TCP
     * byte streams are independent.
     */
    private void handleClient(
            PlatformDeviceConnection connection) {

        LengthFieldFrameDecoder frameDecoder = new LengthFieldFrameDecoder();

        byte[] readBuffer = new byte[READ_BUFFER_SIZE];

        try {

            InputStream input = connection.inputStream();

            while (running.get() && connection.isOpen()) {

                int bytesRead = input.read(readBuffer);

                // EOF: remote device disconnected unexpectedly.
                if (bytesRead == -1) {
                    break;
                }

                List<byte[]> frames;

                try {

                    frames = frameDecoder.decode(
                            readBuffer,
                            0,
                            bytesRead);

                } catch (IllegalArgumentException exception) {

                    LOGGER.warning(
                            "Invalid TCP frame from "
                                    + connection.remoteAddress()
                                    + ": " + exception.getMessage());

                    messageHandler.recordProtocolError();

                    break;
                }

                boolean closeConnection = false;

                for (byte[] frame : frames) {

                    Message message;

                    try {

                        message = jsonDecoder.decode(frame);

                    } catch (IOException | IllegalArgumentException exception) {

                        LOGGER.warning(
                                "Invalid JSON message from "
                                        + connection.remoteAddress());

                        messageHandler.recordProtocolError();

                        closeConnection = true;

                        break;
                    }

                    MessageHandlingResult result = messageHandler.handle(
                            message,
                            connection);

                    if (result == MessageHandlingResult.CLOSE_CONNECTION) {

                        closeConnection = true;

                        break;
                    }
                }

                if (closeConnection) {
                    break;
                }
            }

        } catch (SocketException exception) {

            if (running.get() && connection.isOpen()) {

                LOGGER.log(
                        Level.WARNING,
                        "Socket error for " + connection.remoteAddress(),
                        exception);
            }

        } catch (IOException exception) {

            if (running.get()) {

                LOGGER.log(
                        Level.WARNING,
                        "I/O error for " + connection.remoteAddress(),
                        exception);
            }

        } catch (RuntimeException exception) {

            LOGGER.log(
                    Level.SEVERE,
                    "Unexpected error while processing "
                            + connection.remoteAddress(),
                    exception);

        } finally {

            closeManagedConnection(connection);
        }
    }

    /**
     * Closes a connection and reports its closure exactly once.
     */
    private void closeManagedConnection(
            PlatformDeviceConnection connection) {

        String connectionId = connection.connectionId();

        // Only the thread that removes the connection performs cleanup.
        if (!connections.remove(connectionId, connection)) {
            return;
        }

        try {

            connection.close();

        } catch (IOException exception) {

            LOGGER.log(
                    Level.WARNING,
                    "Error closing connection " + connectionId,
                    exception);

        } finally {

            try {

                messageHandler.onConnectionClosed(connection);

            } catch (RuntimeException exception) {

                LOGGER.log(
                        Level.SEVERE,
                        "Connection cleanup callback failed",
                        exception);
            }

            if (admittedConnections.remove(connectionId)) {
                connectionPermits.release();
            }

            LOGGER.info(
                    "Closed connection " + connectionId);
        }
    }

    /**
     * Schedules heartbeat and pending-command maintenance.
     */
    private void startMaintenance() {

        long periodMillis = Math.max(
                100,
                Math.min(
                        config.heartbeatInterval().toMillis(),
                        config.commandTimeout().toMillis()));

        maintenanceExecutor.scheduleAtFixedRate(
                this::runMaintenanceSafely,
                periodMillis,
                periodMillis,
                TimeUnit.MILLISECONDS);
    }

    /**
     * Runs periodic maintenance without allowing an exception
     * to cancel future scheduled executions.
     */
    private void runMaintenanceSafely() {

        try {

            Instant now = Instant.now();

            // 1. Detect devices that missed their heartbeats.
            List<DeviceSession> inactiveDevices = heartbeatManager.markInactiveDevices(now);

            for (DeviceSession session : inactiveDevices) {

                PlatformDeviceConnection connection = connections.get(
                        session.connection().connectionId());

                if (connection != null) {

                    LOGGER.warning(
                            "Heartbeat timeout for device "
                                    + session.deviceId());

                    closeManagedConnection(connection);
                }
            }

            // 2. Expire commands that did not receive an ACK.
            List<ExpiredCommand> expiredCommands = messageHandler.expirePendingCommands(now);

            for (ExpiredCommand command : expiredCommands) {

                LOGGER.warning(
                        "Command timed out: "
                                + command.commandId()
                                + " for device "
                                + command.deviceId());
            }

        } catch (RuntimeException exception) {

            LOGGER.log(
                    Level.SEVERE,
                    "Gateway maintenance task failed",
                    exception);
        }
    }

    /**
     * Sends a management command to an online device.
     */
    public Message sendCommand(
            String deviceId,
            String command) throws IOException {

        return messageHandler.sendCommand(
                deviceId,
                command);
    }

    /**
     * Returns a snapshot of the current Gateway statistics.
     */
    public GatewayStatsSnapshot getStatsSnapshot() {

        return messageHandler.getStatsSnapshot();
    }

    /**
     * Returns all registered device sessions.
     */
    public List<DeviceSession> getDeviceSessions() {

        return deviceRegistry.getAllSessions();
    }

    /**
     * Returns the number of commands awaiting acknowledgement.
     */
    public int getPendingCommandCount() {

        return messageHandler.getPendingCommandCount();
    }

    /**
     * Returns the actual TCP listening port.
     *
     * Useful when the server is configured with port 0.
     */
    public int getBoundPort() {

        ServerSocket listener = serverSocket;

        if (listener == null || !listener.isBound()) {
            throw new IllegalStateException(
                    "Gateway is not currently bound");
        }

        return listener.getLocalPort();
    }

    /**
     * Gracefully shuts down the Gateway.
     */
    @Override
    public void close() {

        if (!closed.compareAndSet(false, true)) {
            return;
        }

        LOGGER.info("Shutting down Platform Threads Gateway");

        running.set(false);

        // 1. Stop accepting new connections.
        ServerSocket listener = serverSocket;

        if (listener != null) {

            try {
                listener.close();

            } catch (IOException exception) {

                LOGGER.log(
                        Level.WARNING,
                        "Error closing server socket",
                        exception);
            }
        }

        // 2. Close all active client connections.
        for (PlatformDeviceConnection connection : connections.values()) {

            closeManagedConnection(connection);
        }

        // 3. Stop maintenance scheduling.
        maintenanceExecutor.shutdownNow();

        // 4. Allow client tasks to finish.
        clientExecutor.shutdown();

        try {

            if (!clientExecutor.awaitTermination(
                    5,
                    TimeUnit.SECONDS)) {

                clientExecutor.shutdownNow();
            }

        } catch (InterruptedException exception) {

            clientExecutor.shutdownNow();

            Thread.currentThread().interrupt();
        }

        LOGGER.info("Platform Threads Gateway stopped");
    }

    /**
     * Starts the management console on a separate platform thread.
     *
     * The console must not block the TCP accept loop.
     */
    private void startManagementConsole() {

        Thread.ofPlatform()
                .name("platform-gateway-management")
                .daemon()
                .start(new GatewayManagementConsole(this));
    }
}
