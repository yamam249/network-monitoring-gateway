
package com.networkmonitoring.simulator;

import com.fasterxml.jackson.databind.JsonNode;

import com.networkmonitoring.common.framing.LengthFieldFrameDecoder;
import com.networkmonitoring.common.framing.LengthFieldFrameEncoder;

import com.networkmonitoring.common.message.Message;
import com.networkmonitoring.common.message.MessageType;

import com.networkmonitoring.common.model.AcknowledgementData;
import com.networkmonitoring.common.model.AlertData;
import com.networkmonitoring.common.model.CommandData;
import com.networkmonitoring.common.model.DeviceInfo;
import com.networkmonitoring.common.model.DisconnectData;
import com.networkmonitoring.common.model.MetricData;
import com.networkmonitoring.common.model.RegistrationAckData;

import com.networkmonitoring.common.protocol.JsonMessageDecoder;
import com.networkmonitoring.common.protocol.JsonMessageEncoder;
import com.networkmonitoring.common.protocol.MessagePayloadMapper;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

import java.net.Socket;

import java.time.Instant;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import java.util.concurrent.atomic.AtomicBoolean;


public class DeviceConnection implements AutoCloseable {

    private static final long DEFAULT_HEARTBEAT_INTERVAL_MS = 5000L;
    private static final long DEFAULT_METRIC_INTERVAL_MS = 4000L;

    private final String deviceId;
    private final String host;
    private final int port;

    private final DeviceInfo deviceInfo;
    private final MetricsGenerator metricsGenerator;

    private final LengthFieldFrameEncoder frameEncoder =
            new LengthFieldFrameEncoder();

    private final LengthFieldFrameDecoder frameDecoder =
            new LengthFieldFrameDecoder();

    private final JsonMessageEncoder jsonEncoder =
            new JsonMessageEncoder();

    private final JsonMessageDecoder jsonDecoder =
            new JsonMessageDecoder();

    private final MessagePayloadMapper payloadMapper =
            new MessagePayloadMapper();


    /*
     * Indicates whether this device connection is currently running.
     */
    private final AtomicBoolean running = new AtomicBoolean(false);


    /*
     * Prevents multiple messages from being written simultaneously.
     */
    private final Object sendLock = new Object();


    private Socket socket;
    private OutputStream outputStream;

    private ScheduledExecutorService scheduler;

    private Thread readerThread;

    private long heartbeatIntervalMs = DEFAULT_HEARTBEAT_INTERVAL_MS;


    // ------------------------------------------------------------
    // Constructor
    // ------------------------------------------------------------

    public DeviceConnection(
            String deviceId,
            String host,
            int port,
            DeviceInfo deviceInfo,
            MetricsGenerator metricsGenerator
    ) {

        this.deviceId = Objects.requireNonNull(
                deviceId,
                "deviceId must not be null"
        );

        this.host = Objects.requireNonNull(
                host,
                "host must not be null"
        );

        this.port = port;

        this.deviceInfo = Objects.requireNonNull(
                deviceInfo,
                "deviceInfo must not be null"
        );

        this.metricsGenerator = Objects.requireNonNull(
                metricsGenerator,
                "metricsGenerator must not be null"
        );
    }


    // ------------------------------------------------------------
    // Start the device connection
    // ------------------------------------------------------------

    /**
     * Connects to the Gateway, registers the device,
     * starts the reader thread and schedules periodic tasks.
     *
     * If startup fails, resources are cleaned up and the
     * connection can be attempted again.
     */
    public synchronized void start() throws IOException {

        if (!running.compareAndSet(false, true)) {
            return;
        }

        try {

            // Clear any incomplete frame data from a previous connection.
            frameDecoder.reset();

            // Establish the TCP connection.
            this.socket = new Socket(host, port);

            this.outputStream = socket.getOutputStream();

            // Register the device with the Gateway.
            sendRegister();

            // Start listening for messages from the Gateway.
            startReaderLoop();

            // Start periodic heartbeats and metric reports.
            startPeriodicTasks();

        } catch (IOException | RuntimeException exception) {

            // Reset the running state and release resources.
            stopAndCleanup();

            throw exception;
        }
    }


    // ------------------------------------------------------------
    // Registration
    // ------------------------------------------------------------

    /**
     * Sends the REGISTER message to the Gateway.
     */
    private void sendRegister() throws IOException {

        JsonNode payload = payloadMapper.toPayload(
                MessageType.REGISTER,
                deviceInfo
        );

        Message registerMsg = new Message(
                UUID.randomUUID().toString(),
                null,
                MessageType.REGISTER,
                deviceId,
                Instant.now().toEpochMilli(),
                payload
        );

        sendMessage(registerMsg);
    }


    // ------------------------------------------------------------
    // Heartbeat
    // ------------------------------------------------------------

    /**
     * Sends a HEARTBEAT message to indicate that the
     * device is still active.
     */
    public void sendHeartbeat() throws IOException {

        JsonNode payload = payloadMapper.toPayload(
                MessageType.HEARTBEAT,
                null
        );

        Message heartbeatMsg = new Message(
                UUID.randomUUID().toString(),
                null,
                MessageType.HEARTBEAT,
                deviceId,
                Instant.now().toEpochMilli(),
                payload
        );

        sendMessage(heartbeatMsg);
    }


    // ------------------------------------------------------------
    // Metrics and alerts
    // ------------------------------------------------------------

    /**
     * Generates monitoring metrics and sends them to the Gateway.
     *
     * It also checks whether the generated metrics require
     * any alerts to be reported.
     */
    public void sendMetricsAndAlerts() throws IOException {

        // Generate CPU, memory and network metrics.
        MetricData metrics = metricsGenerator.generateMetrics();

        JsonNode metricPayload = payloadMapper.toPayload(
                MessageType.METRIC,
                metrics
        );

        Message metricMsg = new Message(
                UUID.randomUUID().toString(),
                null,
                MessageType.METRIC,
                deviceId,
                Instant.now().toEpochMilli(),
                metricPayload
        );

        sendMessage(metricMsg);


        // Generate alerts based on the current metrics.
        List<AlertData> alerts =
                metricsGenerator.generateAlerts(metrics);


        for (AlertData alert : alerts) {

            JsonNode alertPayload = payloadMapper.toPayload(
                    MessageType.ALERT,
                    alert
            );

            Message alertMsg = new Message(
                    UUID.randomUUID().toString(),
                    null,
                    MessageType.ALERT,
                    deviceId,
                    Instant.now().toEpochMilli(),
                    alertPayload
            );

            sendMessage(alertMsg);
        }
    }


    // ------------------------------------------------------------
    // Acknowledgement
    // ------------------------------------------------------------

    /**
     * Sends an ACK message after processing a Gateway command.
     *
     * The correlationId must reference the original COMMAND
     * message's messageId, not its commandId.
     */
    private void sendAck(
            String commandId,
            String commandMessageId,
            String status
    ) throws IOException {

        AcknowledgementData ackData =
                new AcknowledgementData(commandId, status);

        JsonNode payload = payloadMapper.toPayload(
                MessageType.ACK,
                ackData
        );

        Message ackMsg = new Message(
                UUID.randomUUID().toString(),
                commandMessageId,
                MessageType.ACK,
                deviceId,
                Instant.now().toEpochMilli(),
                payload
        );

        sendMessage(ackMsg);
    }


    // ------------------------------------------------------------
    // Explicit disconnection
    // ------------------------------------------------------------

    /**
     * Sends a DISCONNECT message to the Gateway.
     *
     * This is a best-effort operation because the connection
     * might already be closed.
     */
    public void sendDisconnect(String reason) {

        if (outputStream == null || socket == null || socket.isClosed()) {
            return;
        }

        try {

            DisconnectData disconnectData =
                    new DisconnectData(reason);

            JsonNode payload = payloadMapper.toPayload(
                    MessageType.DISCONNECT,
                    disconnectData
            );

            Message disconnectMsg = new Message(
                    UUID.randomUUID().toString(),
                    null,
                    MessageType.DISCONNECT,
                    deviceId,
                    Instant.now().toEpochMilli(),
                    payload
            );

            sendMessage(disconnectMsg);

        } catch (IOException ignored) {

            // Best-effort graceful disconnect.
        }
    }


    // ------------------------------------------------------------
    // Send a message
    // ------------------------------------------------------------

    /**
     * Converts a Message into framed JSON bytes and sends it
     * through the TCP connection.
     *
     * The lock prevents concurrent messages from interleaving.
     */
    private void sendMessage(Message message) throws IOException {

        byte[] jsonBytes = jsonEncoder.encode(message);

        byte[] framedBytes = frameEncoder.encode(jsonBytes);

        synchronized (sendLock) {

            if (outputStream == null || !running.get()) {

                throw new IOException(
                        "Connection is closed for device " + deviceId
                );
            }

            outputStream.write(framedBytes);

            outputStream.flush();
        }
    }


    // ------------------------------------------------------------
    // Reader thread
    // ------------------------------------------------------------

    /**
     * Starts a virtual thread that continuously reads messages
     * sent by the Gateway.
     */
    private void startReaderLoop() throws IOException {

        InputStream inputStream = socket.getInputStream();


        this.readerThread = Thread.ofVirtual()
                .name("sim-reader-" + deviceId)
                .start(() -> {

                    byte[] buffer = new byte[4096];

                    try {

                        while (running.get()) {

                            int bytesRead = inputStream.read(buffer);

                            // Gateway closed the connection.
                            if (bytesRead == -1) {
                                break;
                            }


                            // Reconstruct complete TCP frames.
                            List<byte[]> frames = frameDecoder.decode(
                                    buffer,
                                    0,
                                    bytesRead
                            );


                            for (byte[] frame : frames) {

                                // Convert JSON bytes into a Message.
                                Message incoming =
                                        jsonDecoder.decode(frame);

                                // Process the received message.
                                handleIncomingMessage(incoming);
                            }
                        }

                    } catch (IOException | RuntimeException exception) {

                        if (running.get()) {

                            System.err.println(
                                    "[" + deviceId + "] Read error: "
                                            + exception.getMessage()
                            );
                        }

                    } finally {

                        // Clean up when the reader stops.
                        stopAndCleanup();
                    }
                });
    }


    // ------------------------------------------------------------
    // Handle incoming Gateway messages
    // ------------------------------------------------------------

    /**
     * Processes messages received from the Gateway.
     */
    private void handleIncomingMessage(Message message)
            throws IOException {

        if (message == null || message.type() == null) {
            return;
        }

        switch (message.type()) {

            // --------------------------------------------
            // Registration acknowledgement
            // --------------------------------------------

            case REGISTER_ACK -> {

                RegistrationAckData ackData =
                        payloadMapper.fromPayload(
                                MessageType.REGISTER_ACK,
                                message.payload(),
                                RegistrationAckData.class
                        );

                if (ackData.heartbeatIntervalMs() > 0) {

                    this.heartbeatIntervalMs =
                            ackData.heartbeatIntervalMs();

                    // Use the heartbeat interval provided by the Gateway.
                    restartPeriodicTasks();
                }

                System.out.println(
                        "[" + deviceId + "] Registered: "
                                + ackData.status()
                                + " (heartbeat="
                                + this.heartbeatIntervalMs
                                + "ms)"
                );
            }


            // --------------------------------------------
            // Gateway command
            // --------------------------------------------

            case COMMAND -> {

                CommandData commandData =
                        payloadMapper.fromPayload(
                                MessageType.COMMAND,
                                message.payload(),
                                CommandData.class
                        );

                String targetCommandId =
                        (commandData.commandId() != null
                                && !commandData.commandId().isBlank())
                                ? commandData.commandId()
                                : message.messageId();


                /*
                 * Pass both identifiers:
                 *
                 * commandId      -> Identifies the command.
                 * messageId      -> Identifies the original COMMAND message.
                 */
                handleCommand(
                        targetCommandId,
                        commandData,
                        message.messageId()
                );
            }


            // --------------------------------------------
            // Gateway error
            // --------------------------------------------

            case ERROR -> System.err.println(
                    "[" + deviceId + "] Gateway error: "
                            + message.payload()
            );


            default -> {

                // Ignore unexpected message types on client side.
            }
        }
    }


    // ------------------------------------------------------------
    // Process Gateway commands
    // ------------------------------------------------------------

    /**
     * Executes the received command and sends an ACK.
     */
    private void handleCommand(
            String commandId,
            CommandData commandData,
            String commandMessageId
    ) throws IOException {

        String commandName = commandData.command();

        switch (commandName) {

            // --------------------------------------------
            // GET_STATUS
            // --------------------------------------------

            case "GET_STATUS" -> {

                System.out.println(
                        "[" + deviceId + "] Status: RUNNING "
                                + "(heartbeatIntervalMs="
                                + heartbeatIntervalMs
                                + ", commandId=" + commandId + ")"
                );

                sendAck(
                        commandId,
                        commandMessageId,
                        "SUCCESS"
                );
            }


            // --------------------------------------------
            // RESTART_SIMULATION
            // --------------------------------------------

            case "RESTART_SIMULATION" -> {

                /*
                 * This is a simulated restart.
                 *
                 * We do not reset the frame decoder here because
                 * it maintains TCP framing state, not simulation state.
                 */

                System.out.println(
                        "[" + deviceId
                                + "] Simulation state reset "
                                + "(commandId=" + commandId + ")"
                );

                sendAck(
                        commandId,
                        commandMessageId,
                        "SUCCESS"
                );
            }


            // --------------------------------------------
            // Unsupported command
            // --------------------------------------------

            default -> {

                sendAck(
                        commandId,
                        commandMessageId,
                        "UNSUPPORTED"
                );
            }
        }
    }


    // ------------------------------------------------------------
    // Periodic tasks
    // ------------------------------------------------------------

    /**
     * Creates a scheduler that periodically sends heartbeats
     * and monitoring metrics.
     */
    private synchronized void startPeriodicTasks() {

        stopSchedulerOnly();


        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {

            Thread t = new Thread(
                    r,
                    "sim-scheduler-" + deviceId
            );

            t.setDaemon(true);

            return t;
        });


        // Schedule periodic heartbeats.
        this.scheduler.scheduleAtFixedRate(() -> {

            if (!running.get()) {
                return;
            }

            try {

                sendHeartbeat();

            } catch (IOException exception) {

                stopAndCleanup();
            }

        }, heartbeatIntervalMs, heartbeatIntervalMs, TimeUnit.MILLISECONDS);


        // Schedule periodic monitoring metrics and alerts.
        this.scheduler.scheduleAtFixedRate(() -> {

            if (!running.get()) {
                return;
            }

            try {

                sendMetricsAndAlerts();

            } catch (IOException exception) {

                stopAndCleanup();
            }

        }, DEFAULT_METRIC_INTERVAL_MS,
                DEFAULT_METRIC_INTERVAL_MS,
                TimeUnit.MILLISECONDS);
    }


    // ------------------------------------------------------------
    // Restart periodic tasks
    // ------------------------------------------------------------

    /**
     * Restarts periodic tasks when the Gateway provides
     * a new heartbeat interval.
     */
    private synchronized void restartPeriodicTasks() {

        if (running.get()) {
            startPeriodicTasks();
        }
    }


    // ------------------------------------------------------------
    // Stop scheduler
    // ------------------------------------------------------------

    /**
     * Stops the scheduler without closing the TCP connection.
     */
    private synchronized void stopSchedulerOnly() {

        if (scheduler != null) {

            scheduler.shutdownNow();

            scheduler = null;
        }
    }


    // ------------------------------------------------------------
    // Cleanup resources
    // ------------------------------------------------------------

    /**
     * Stops periodic tasks and closes the socket.
     *
     * The AtomicBoolean ensures that cleanup happens only once.
     */
    private synchronized void stopAndCleanup() {

        if (!running.compareAndSet(true, false)) {
            return;
        }

        // Stop heartbeat and metrics scheduling.
        stopSchedulerOnly();


        synchronized (sendLock) {

            if (socket != null && !socket.isClosed()) {

                try {

                    socket.close();

                } catch (IOException ignored) {

                    // Ignore close errors.
                }
            }

            socket = null;

            outputStream = null;
        }
    }


    // ------------------------------------------------------------
    // Getters
    // ------------------------------------------------------------

    public boolean isRunning() {

        return running.get();
    }

    public String getDeviceId() {

        return deviceId;
    }


    // ------------------------------------------------------------
    // Close the connection
    // ------------------------------------------------------------

    /**
     * Sends a graceful DISCONNECT message and releases resources.
     */
    @Override
    public void close() {

        if (running.get()) {

            sendDisconnect("Client shutting down");
        }

        stopAndCleanup();
    }
}
