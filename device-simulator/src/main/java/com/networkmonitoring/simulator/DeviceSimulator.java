 package com.networkmonitoring.simulator;

import com.networkmonitoring.common.model.DeviceInfo;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class DeviceSimulator {

    private static final String DEFAULT_HOST = "localhost";
    private static final int DEFAULT_PORT = 9090;
    private static final int DEFAULT_DEVICE_COUNT = 5;
    private static final long RECONNECT_CHECK_INTERVAL_SECONDS = 10L;

    private final String host;
    private final int port;
    private final int deviceCount;
    private final MetricsGenerator metricsGenerator = new MetricsGenerator();
    private final List<DeviceConnection> connections = new ArrayList<>();
    private final AtomicBoolean running = new AtomicBoolean(false);

    private ScheduledExecutorService reconnectScheduler;

    public DeviceSimulator(String host, int port, int deviceCount) {
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("Host must not be empty");
        }
        if (port <= 0 || port > 65535) {
            throw new IllegalArgumentException("Port must be between 1 and 65535");
        }
        if (deviceCount <= 0) {
            throw new IllegalArgumentException("Device count must be greater than 0");
        }
        this.host = host;
        this.port = port;
        this.deviceCount = deviceCount;
    }

    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }

        String[] deviceTypes = {"ROUTER", "SWITCH", "SERVER", "FIREWALL"};
        String[] locations = {"DC-RACK-1", "DC-RACK-2", "EDGE-LAB", "CORE-ROOM"};

        for (int i = 1; i <= deviceCount; i++) {
            String deviceId = String.format(Locale.ROOT, "NODE-%03d", i);
            String deviceName = deviceId + " - "
                    + deviceTypes[(i - 1) % deviceTypes.length]
                    + " (" + locations[(i - 1) % locations.length] + ")";
            DeviceInfo info = new DeviceInfo(deviceName);
            DeviceConnection connection = new DeviceConnection(
                    deviceId,
                    host,
                    port,
                    info,
                    metricsGenerator
            );
            connections.add(connection);
            connectSafely(connection);
        }

        startReconnectMonitor();
    }

    private void connectSafely(DeviceConnection connection) {
        try {
            connection.start();
        } catch (IOException e) {
            System.err.println("[" + connection.getDeviceId() + "] Connection failed: "
                    + e.getMessage() + " (will retry)");
        }
    }

    private void startReconnectMonitor() {
        this.reconnectScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "sim-reconnect-monitor");
            t.setDaemon(true);
            return t;
        });

        this.reconnectScheduler.scheduleAtFixedRate(() -> {
            if (!running.get()) {
                return;
            }
            for (DeviceConnection connection : connections) {
                if (!connection.isRunning()) {
                    System.out.println("[" + connection.getDeviceId() + "] Reconnecting...");
                    connectSafely(connection);
                }
            }
        }, RECONNECT_CHECK_INTERVAL_SECONDS, RECONNECT_CHECK_INTERVAL_SECONDS, TimeUnit.SECONDS);
    }

    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        if (reconnectScheduler != null) {
            reconnectScheduler.shutdownNow();
        }
        for (DeviceConnection connection : connections) {
            connection.close();
        }
    }
 public static void main(String[] args) {
        String host = args.length >= 1 ? args[0] : DEFAULT_HOST;
        int port = args.length >= 2 ? Integer.parseInt(args[1]) : DEFAULT_PORT;
        int deviceCount = args.length >= 3 ? Integer.parseInt(args[2]) : DEFAULT_DEVICE_COUNT;

        DeviceSimulator simulator = new DeviceSimulator(host, port, deviceCount);
        Runtime.getRuntime().addShutdownHook(new Thread(simulator::stop));

        System.out.println("Starting DeviceSimulator -> host=" + host
                + ", port=" + port + ", devices=" + deviceCount);
        simulator.start();
    }
}