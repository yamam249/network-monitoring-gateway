
package com.networkmonitoring.simulator;

import com.networkmonitoring.common.model.DeviceInfo;

import java.io.IOException;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import java.util.concurrent.CountDownLatch;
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

    private final MetricsGenerator metricsGenerator =
            new MetricsGenerator();

    private final List<DeviceConnection> connections =
            new ArrayList<>();

    private final AtomicBoolean running =
            new AtomicBoolean(false);


    private ScheduledExecutorService reconnectScheduler;


    // ------------------------------------------------------------
    // Constructor
    // ------------------------------------------------------------

    public DeviceSimulator(
            String host,
            int port,
            int deviceCount
    ) {

        if (host == null || host.isBlank()) {

            throw new IllegalArgumentException(
                    "Host must not be empty"
            );
        }

        if (port <= 0 || port > 65535) {

            throw new IllegalArgumentException(
                    "Port must be between 1 and 65535"
            );
        }

        if (deviceCount <= 0) {

            throw new IllegalArgumentException(
                    "Device count must be greater than 0"
            );
        }

        this.host = host;

        this.port = port;

        this.deviceCount = deviceCount;
    }


    // ------------------------------------------------------------
    // Start the simulator
    // ------------------------------------------------------------

    /**
     * Creates the configured number of simulated devices.
     *
     * Every device gets its own DeviceConnection and TCP socket.
     */
    public void start() {

        if (!running.compareAndSet(false, true)) {
            return;
        }


        String[] deviceTypes = {
                "ROUTER",
                "SWITCH",
                "SERVER",
                "FIREWALL"
        };

        String[] locations = {
                "DC-RACK-1",
                "DC-RACK-2",
                "EDGE-LAB",
                "CORE-ROOM"
        };


        for (int i = 1; i <= deviceCount; i++) {

            String deviceId = String.format(
                    Locale.ROOT,
                    "NODE-%03d",
                    i
            );

            String deviceName = deviceId + " - "
                    + deviceTypes[(i - 1) % deviceTypes.length]
                    + " (" + locations[(i - 1) % locations.length] + ")";


            DeviceInfo info = new DeviceInfo(deviceName);


            // Create a separate connection for each simulated device.
            DeviceConnection connection = new DeviceConnection(
                    deviceId,
                    host,
                    port,
                    info,
                    metricsGenerator
            );


            connections.add(connection);


            // Attempt the initial connection.
            connectSafely(connection);
        }


        // Start monitoring connections that need to reconnect.
        startReconnectMonitor();
    }


    // ------------------------------------------------------------
    // Connect safely
    // ------------------------------------------------------------

    /**
     * Attempts to establish a connection without stopping
     * the entire simulator if one device fails.
     */
    private void connectSafely(DeviceConnection connection) {

        try {

            connection.start();

        } catch (IOException exception) {

            System.err.println(
                    "[" + connection.getDeviceId()
                            + "] Connection failed: "
                            + exception.getMessage()
                            + " (will retry)"
            );
        }
    }


    // ------------------------------------------------------------
    // Reconnection monitor
    // ------------------------------------------------------------

    /**
     * Periodically checks whether any device connection has stopped.
     *
     * If a connection is no longer running, it attempts to reconnect.
     */
    private void startReconnectMonitor() {

        this.reconnectScheduler =
                Executors.newSingleThreadScheduledExecutor(r -> {

                    Thread t = new Thread(
                            r,
                            "sim-reconnect-monitor"
                    );

                    t.setDaemon(true);

                    return t;
                });


        this.reconnectScheduler.scheduleAtFixedRate(() -> {

            if (!running.get()) {
                return;
            }


            for (DeviceConnection connection : connections) {

                if (!connection.isRunning()) {

                    System.out.println(
                            "[" + connection.getDeviceId()
                                    + "] Reconnecting..."
                    );

                    connectSafely(connection);
                }
            }

        }, RECONNECT_CHECK_INTERVAL_SECONDS,
                RECONNECT_CHECK_INTERVAL_SECONDS,
                TimeUnit.SECONDS);
    }


    // ------------------------------------------------------------
    // Stop the simulator
    // ------------------------------------------------------------

    /**
     * Stops reconnection monitoring and closes all device connections.
     */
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


    // ------------------------------------------------------------
    // Main method
    // ------------------------------------------------------------

    /**
     * Starts the Device Simulator.
     *
     * The main thread waits while the simulator is running.
     * This prevents the JVM from exiting while only daemon
     * threads and virtual threads are active.
     */
    public static void main(String[] args) {

        String host = args.length >= 1
                ? args[0]
                : DEFAULT_HOST;

        int port = args.length >= 2
                ? Integer.parseInt(args[1])
                : DEFAULT_PORT;

        int deviceCount = args.length >= 3
                ? Integer.parseInt(args[2])
                : DEFAULT_DEVICE_COUNT;


        DeviceSimulator simulator = new DeviceSimulator(
                host,
                port,
                deviceCount
        );


        /*
         * Keeps the main thread waiting until the application
         * receives a shutdown signal.
         */
        CountDownLatch shutdownLatch = new CountDownLatch(1);


        /*
         * The shutdown hook gracefully stops the simulator
         * when the JVM is terminating.
         */
        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {

                    simulator.stop();

                    shutdownLatch.countDown();

                }, "device-simulator-shutdown")
        );


        System.out.println(
                "Starting DeviceSimulator -> host=" + host
                        + ", port=" + port
                        + ", devices=" + deviceCount
        );


        // Start all simulated devices.
        simulator.start();


        try {

            // Keep the main thread alive.
            shutdownLatch.await();

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            simulator.stop();
        }
    }
}
