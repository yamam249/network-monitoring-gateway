
package com.networkmonitoring.nio;

import com.networkmonitoring.common.message.Message;

import com.networkmonitoring.core.device.DeviceSession;
import com.networkmonitoring.core.stats.GatewayStatsSnapshot;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;

import java.util.List;


public final class GatewayManagementConsole implements Runnable {

    private final NioGatewayServer server;

    public GatewayManagementConsole(NioGatewayServer server) {
        this.server = server;
    }

    @Override
    public void run() {

        BufferedReader reader = new BufferedReader(
                new InputStreamReader(System.in)
        );

        printHelp();

        try {

            while (true) {

                System.out.print("nio-gateway> ");

                String line = reader.readLine();

                if (line == null) {
                    break;
                }

                line = line.trim();

                if (line.isEmpty()) {
                    continue;
                }

                String[] parts = line.split("\\s+");

                String command = parts[0].toLowerCase();

                try {

                    switch (command) {

                        case "help" -> printHelp();

                        case "stats" -> showStats();

                        case "devices" -> showDevices();

                        case "pending" -> showPendingCommands();

                        case "send" -> sendCommand(parts);

                        case "exit" -> {
                            System.out.println(
                                    "Management console closed. "
                                            + "NIO Gateway is still running."
                            );
                            return;
                        }

                        case "shutdown" -> {
                            System.out.println(
                                    "Shutting down NIO Gateway..."
                            );
                            server.close();
                            return;
                        }

                        default -> System.out.println(
                                "Unknown command. "
                                        + "Type 'help' for available commands."
                        );
                    }

                } catch (
                        IOException |
                        IllegalArgumentException |
                        IllegalStateException exception
                ) {

                    System.out.println(
                            "Operation failed: "
                                    + exception.getMessage()
                    );
                }
            }

        } catch (IOException exception) {

            System.err.println(
                    "Management console error: "
                            + exception.getMessage()
            );
        }
    }


    // ------------------------------------------------------------
    // Display available commands
    // ------------------------------------------------------------

    private void printHelp() {

        System.out.println();

        System.out.println(
                "===== NIO Gateway Management ====="
        );

        System.out.println("help");
        System.out.println("    Display available commands.");

        System.out.println("stats");
        System.out.println("    Display Gateway statistics.");

        System.out.println("devices");
        System.out.println("    Display registered devices.");

        System.out.println("send <deviceId> <command>");
        System.out.println(
                "    Send GET_STATUS or RESTART_SIMULATION."
        );

        System.out.println("pending");
        System.out.println(
                "    Display the number of pending commands."
        );

        System.out.println("exit");
        System.out.println(
                "    Exit this console without stopping the Gateway."
        );

        System.out.println("shutdown");
        System.out.println("    Stop the NIO Gateway.");

        System.out.println("==================================");

        System.out.println();
    }


    // ------------------------------------------------------------
    // Display Gateway statistics
    // ------------------------------------------------------------

    private void showStats() {

        GatewayStatsSnapshot stats =
                server.stats().snapshot();

        System.out.println();

        System.out.println(
                "========== Gateway Statistics =========="
        );

        System.out.println(
                "Total accepted connections: "
                        + stats.totalAccepted()
        );

        System.out.println(
                "Currently active connections: "
                        + stats.currentlyActive()
        );

        System.out.println(
                "Messages received: "
                        + stats.messagesReceived()
        );

        System.out.println(
                "Messages sent: "
                        + stats.messagesSent()
        );

        System.out.println(
                "Disconnected devices: "
                        + stats.disconnectedDevices()
        );

        System.out.println(
                "Protocol errors: "
                        + stats.protocolErrors()
        );

        System.out.println(
                "========================================="
        );

        System.out.println();
    }


    // ------------------------------------------------------------
    // Display registered devices
    // ------------------------------------------------------------

    private void showDevices() {

        List<DeviceSession> sessions =
                server.deviceRegistry().getAllSessions();

        if (sessions.isEmpty()) {

            System.out.println("No registered devices.");

            return;
        }

        System.out.println();

        System.out.println(
                "========== Registered Devices =========="
        );

        for (DeviceSession session : sessions) {

            System.out.println();

            System.out.println(
                    "Device ID: " + session.deviceId()
            );

            System.out.println(
                    "Device name: " + session.deviceName()
            );

            System.out.println(
                    "Status: " + session.status()
            );

            System.out.println(
                    "Connection ID: "
                            + session.connection().connectionId()
            );

            System.out.println(
                    "Last seen: " + session.lastSeenAt()
            );

            if (session.latestMetrics() != null) {

                System.out.println(
                        "Latest metrics: "
                                + session.latestMetrics()
                );
            }

            if (session.latestAlert() != null) {

                System.out.println(
                        "Latest alert: "
                                + session.latestAlert()
                );
            }

            if (session.latestAcknowledgement() != null) {

                System.out.println(
                        "Latest acknowledgement: "
                                + session.latestAcknowledgement()
                );
            }
        }

        System.out.println();

        System.out.println(
                "========================================="
        );
    }


    // ------------------------------------------------------------
    // Display pending commands
    // ------------------------------------------------------------

    private void showPendingCommands() {

        System.out.println(
                "Pending commands: "
                        + server.messageHandler()
                                .getPendingCommandCount()
        );
    }


    // ------------------------------------------------------------
    // Send a command to a device
    // ------------------------------------------------------------

    private void sendCommand(String[] parts)
            throws IOException {

        if (parts.length != 3) {

            System.out.println(
                    "Usage: send <deviceId> <command>"
            );

            return;
        }

        String deviceId = parts[1];

        String commandName = parts[2].toUpperCase();

        Message message = server.messageHandler().sendCommand(
                deviceId,
                commandName
        );

        System.out.println();

        System.out.println("Command sent successfully.");

        System.out.println("Device ID: " + deviceId);

        System.out.println("Command: " + commandName);

        System.out.println(
                "Command ID: "
                        + message.payload()
                                .path("commandId")
                                .asText()
        );

        System.out.println(
                "Message ID: " + message.messageId()
        );

        System.out.println();
    }
}
