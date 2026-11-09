package com.networkmonitoring.virtualthreads.server;

import com.networkmonitoring.core.config.GatewayConfig;

import java.time.Duration;

import java.util.logging.Logger;


public final class VirtualThreadsGatewayMain {

    private static final Logger LOGGER =
            Logger.getLogger(
                    VirtualThreadsGatewayMain.class.getName()
            );


    private VirtualThreadsGatewayMain() {
    }


    public static void main(String[] args) throws Exception {

        // Default port: 5001
        int port = args.length >= 1
                ? Integer.parseInt(args[0])
                : 5001;


        // Default maximum simultaneous connections: 200
        int maxConnections = args.length >= 2
                ? Integer.parseInt(args[1])
                : 200;


        // Create Gateway configuration.
        GatewayConfig config = new GatewayConfig(
                port,
                Duration.ofSeconds(5),
                Duration.ofSeconds(15),
                Duration.ofSeconds(10)
        );


        // Create the Virtual Threads Gateway.
        VirtualThreadsGateway gateway =
                new VirtualThreadsGateway(
                        config,
                        maxConnections
                );


        // Register a JVM shutdown hook.
        Runtime.getRuntime().addShutdownHook(
                new Thread(
                        gateway::close,
                        "virtual-gateway-shutdown"
                )
        );


        LOGGER.info(
                "Starting Virtual Threads Gateway..."
        );


        // Start the server.
        try (gateway) {

            gateway.start();
        }
    }
}
