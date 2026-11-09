
package com.networkmonitoring.platformthreads.server;

import com.networkmonitoring.core.config.GatewayConfig;

import java.time.Duration;
import java.util.logging.Logger;

public final class PlatformThreadsGatewayMain {

    private static final Logger LOGGER =
            Logger.getLogger(PlatformThreadsGatewayMain.class.getName());

    private PlatformThreadsGatewayMain() {
    }

    public static void main(String[] args) throws Exception {

        int port = args.length >= 1
                ? Integer.parseInt(args[0])
                : 5000;

        int maxConnections = args.length >= 2
                ? Integer.parseInt(args[1])
                : 200;

        GatewayConfig config = new GatewayConfig(
                port,
                Duration.ofSeconds(5),
                Duration.ofSeconds(15),
                Duration.ofSeconds(10)
        );

        PlatformThreadsGateway gateway =
                new PlatformThreadsGateway(
                        config,
                        maxConnections
                );

        Runtime.getRuntime().addShutdownHook(
                new Thread(
                        gateway::close,
                        "platform-gateway-shutdown"
                )
        );

        LOGGER.info(
                "Starting Platform Threads Gateway..."
        );

        try (gateway) {
            gateway.start();
        }
    }
}
