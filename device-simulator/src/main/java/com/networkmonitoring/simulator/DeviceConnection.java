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
import java.nio.charset.StandardCharsets;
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

    private final LengthFieldFrameEncoder frameEncoder = new LengthFieldFrameEncoder();
    private final LengthFieldFrameDecoder frameDecoder = new LengthFieldFrameDecoder();
    private final JsonMessageEncoder jsonEncoder = new JsonMessageEncoder();
    private final JsonMessageDecoder jsonDecoder = new JsonMessageDecoder();
    private final MessagePayloadMapper payloadMapper = new MessagePayloadMapper();

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final Object sendLock = new Object();

    private Socket socket;
    private OutputStream outputStream;
    private ScheduledExecutorService scheduler;
    private Thread readerThread;
    private long heartbeatIntervalMs = DEFAULT_HEARTBEAT_INTERVAL_MS;

    public DeviceConnection(
            String deviceId,
            String host,
            int port,
            DeviceInfo deviceInfo,
            MetricsGenerator metricsGenerator
    ) {
        this.deviceId = Objects.requireNonNull(deviceId, "deviceId must not be null");
        this.host = Objects.requireNonNull(host, "host must not be null");
        this.port = port;
        this.deviceInfo = Objects.requireNonNull(deviceInfo, "deviceInfo must not be null");
        this.metricsGenerator = Objects.requireNonNull(metricsGenerator, "metricsGenerator must not be null");
    }

    public void start() throws IOException {
        if (!running.compareAndSet(false, true)) {
            return;
        }

        frameDecoder.reset();
        this.socket = new Socket(host, port);
        this.outputStream = socket.getOutputStream();

        sendRegister();
        startReaderLoop();
        startPeriodicTasks();
    }

    private void sendRegister() throws IOException {
        JsonNode payload = payloadMapper.toPayload(MessageType.REGISTER, deviceInfo);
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
    public void sendHeartbeat() throws IOException {
        JsonNode payload = payloadMapper.toPayload(MessageType.HEARTBEAT, null);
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

    public void sendMetricsAndAlerts() throws IOException {
        List<MetricData> metrics = metricsGenerator.generateMetrics();
        for (MetricData metric : metrics) {
            JsonNode payload = payloadMapper.toPayload(MessageType.METRIC, metric);
            Message metricMsg = new Message(
                    UUID.randomUUID().toString(),
                    null,
                    MessageType.METRIC,
                    deviceId,
                    Instant.now().toEpochMilli(),
                    payload
            );
            sendMessage(metricMsg);
        }

        List<AlertData> alerts = metricsGenerator.generateAlerts(metrics);
        for (AlertData alert : alerts) {
            JsonNode payload = payloadMapper.toPayload(MessageType.ALERT, alert);
            Message alertMsg = new Message(
                    UUID.randomUUID().toString(),
                    null,
                    MessageType.ALERT,
                    deviceId,
                    Instant.now().toEpochMilli(),
                    payload
            );
            sendMessage(alertMsg);
        }
    }

    private void sendAck(String correlationId, String status, String details) throws IOException {
        AcknowledgementData ackData = new AcknowledgementData(status, details);
        JsonNode payload = payloadMapper.toPayload(MessageType.ACK, ackData);
        Message ackMsg = new Message(
                UUID.randomUUID().toString(),
                correlationId,
                MessageType.ACK,
                deviceId,
                Instant.now().toEpochMilli(),
                payload
        );
        sendMessage(ackMsg);
    }

    public void sendDisconnect(String reason) {
        if (outputStream == null || socket == null || socket.isClosed()) {
            return;
        }
        try {
            DisconnectData disconnectData = new DisconnectData(reason);
            JsonNode payload = payloadMapper.toPayload(MessageType.DISCONNECT, disconnectData);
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
            // Best-effort graceful disconnect
        }
    }

    private void sendMessage(Message message) throws IOException {
        byte[] jsonBytes = jsonEncoder.encode(message);
        byte[] framedBytes = frameEncoder.encode(jsonBytes);
        synchronized (sendLock) {
            if (outputStream == null || !running.get()) {
                throw new IOException("Connection is closed for device " + deviceId);
            }
            outputStream.write(framedBytes);
            outputStream.flush();
        }
    }

    private void startReaderLoop() {
        InputStream inputStream;
        try {
            inputStream = socket.getInputStream();
        } catch (IOException e) {
            stopAndCleanup();
            return;
        }

        this.readerThread = Thread.ofVirtual().name("sim-reader-" + deviceId).start(() -> {
            byte[] buffer = new byte[4096];
            try {
                while (running.get()) {
                    int bytesRead = inputStream.read(buffer);

        if (bytesRead == -1) {
                        break;
                    }
                    List<byte[]> frames = frameDecoder.decode(buffer, 0, bytesRead);
                    for (byte[] frame : frames) {
                        Message incoming = jsonDecoder.decode(frame);
                        handleIncomingMessage(incoming);
                    }
                }
            } catch (IOException | RuntimeException e) {
                if (running.get()) {
                    System.err.println("[" + deviceId + "] Read error: " + e.getMessage());
                }
            } finally {
                stopAndCleanup();
            }
        });
    }

    private void handleIncomingMessage(Message message) throws IOException {
        if (message == null || message.type() == null) {
            return;
        }

        switch (message.type()) {
            case REGISTER_ACK -> {
                RegistrationAckData ackData = payloadMapper.fromPayload(
                        MessageType.REGISTER_ACK,
                        message.payload(),
                        RegistrationAckData.class
                );
                if (ackData.heartbeatIntervalMs() > 0) {
                    this.heartbeatIntervalMs = ackData.heartbeatIntervalMs();
                    restartPeriodicTasks();
                }
                System.out.println("[" + deviceId + "] Registered: " + ackData.status()
                        + " (heartbeat=" + this.heartbeatIntervalMs + "ms)");
            }
            case COMMAND -> {
                CommandData commandData = payloadMapper.fromPayload(
                        MessageType.COMMAND,
                        message.payload(),
                        CommandData.class
                );
                handleCommand(message.messageId(), commandData);
            }
            case ERROR -> System.err.println("[" + deviceId + "] Gateway error: " + message.payload());
            default -> {
                // Ignore unexpected message types on client side
            }
        }
    }

    private void handleCommand(String commandMessageId, CommandData commandData) throws IOException {
        String commandName = commandData.name();
        switch (commandName) {
            case "GET_STATUS" -> sendAck(
                    commandMessageId,
                    "SUCCESS",
                    "Device " + deviceId + " is RUNNING (heartbeatIntervalMs=" + heartbeatIntervalMs + ")"
            );
            case "RESTART_SIMULATION" -> {
                frameDecoder.reset();
                sendAck(
                        commandMessageId,
                        "SUCCESS",
                        "Simulation state reset for device " + deviceId
                );
            }
            default -> sendAck(
                    commandMessageId,
                    "UNSUPPORTED",
                    "Unsupported command: " + commandName
            );
        }
    }

    private synchronized void startPeriodicTasks() {
        stopSchedulerOnly();
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "sim-scheduler-" + deviceId);
            t.setDaemon(true);
            return t;
        });

        this.scheduler.scheduleAtFixedRate(() -> {
            if (!running.get()) {
                return;
            }
            try {
                sendHeartbeat();
            } catch (IOException e) {
                stopAndCleanup();
            }
        }, heartbeatIntervalMs, heartbeatIntervalMs, TimeUnit.MILLISECONDS);

        this.scheduler.scheduleAtFixedRate(() -> {
            if (!running.get()) {
                return;
            }
            try {
                sendMetricsAndAlerts();
            } catch (IOException e) {
                stopAndCleanup();
            }
        }, DEFAULT_METRIC_INTERVAL_MS, DEFAULT_METRIC_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }
    private synchronized void restartPeriodicTasks() {
        if (running.get()) {
            startPeriodicTasks();
        }
    }

    private void stopSchedulerOnly() {
        if (scheduler != null) {
            scheduler.shutdownNow();
            scheduler = null;
        }
    }

    private void stopAndCleanup() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        stopSchedulerOnly();
        if (socket != null && !socket.isClosed()) {
            try {
                socket.close();
            } catch (IOException ignored) {
                // Ignore close errors
            }
        }
    }

    public boolean isRunning() {
        return running.get();
    }

    public String getDeviceId() {
        return deviceId;
    }

    @Override
    public void close() {
        if (running.get()) {
            sendDisconnect("Client shutting down");
        }
        stopAndCleanup();
    }
}