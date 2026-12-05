package com.networkmonitoring.nio;

import com.networkmonitoring.common.protocol.MessagePayloadMapper;
import com.networkmonitoring.core.config.GatewayConfig;
import com.networkmonitoring.core.registry.DeviceRegistry;
import com.networkmonitoring.core.stats.GatewayStats;

import java.io.IOException;
import java.time.Duration;

public final class GatewayNioMain {

    private static final int DEFAULT_PORT = 9090;
    private static final Duration DEFAULT_HEARTBEAT_INTERVAL = Duration.ofSeconds(5);
    private static final Duration DEFAULT_HEARTBEAT_TIMEOUT = Duration.ofSeconds(15);
    private static final Duration DEFAULT_COMMAND_TIMEOUT = Duration.ofSeconds(10);

    private GatewayNioMain() {
    }

    public static void main(String[] args) throws IOException {
        int port = args.length >= 1 ? Integer.parseInt(args[0]) : DEFAULT_PORT;

        GatewayConfig config = new GatewayConfig(
                port,
                DEFAULT_HEARTBEAT_INTERVAL,
                DEFAULT_HEARTBEAT_TIMEOUT,
                DEFAULT_COMMAND_TIMEOUT);

        DeviceRegistry registry = new DeviceRegistry();
        GatewayStats stats = new GatewayStats();
        MessagePayloadMapper payloadMapper = new MessagePayloadMapper();

        NioGatewayServer server = new NioGatewayServer(config, registry, stats, payloadMapper);
        Runtime.getRuntime().addShutdownHook(new Thread(server::close));

        server.start();

        System.out.println(
                "Gateway NIO started on port " + port);

        // Start the management console on a separate platform thread.
        Thread.ofPlatform()
                .name("nio-gateway-management")
                .daemon(true)
                .start(new GatewayManagementConsole(server));
    }
}