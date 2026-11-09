package com.networkmonitoring.performance;

import com.networkmonitoring.common.protocol.MessagePayloadMapper;
import com.networkmonitoring.core.config.GatewayConfig;
import com.networkmonitoring.core.registry.DeviceRegistry;
import com.networkmonitoring.core.stats.GatewayStats;
import com.networkmonitoring.core.stats.GatewayStatsSnapshot;
import com.networkmonitoring.nio.NioGatewayServer;
import com.networkmonitoring.platformthreads.server.PlatformThreadsGateway;
import com.networkmonitoring.simulator.DeviceSimulator;
import com.networkmonitoring.virtualthreads.server.VirtualThreadsGateway;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

public class GatewayBenchmarkRunner {

    private static final String HOST = "127.0.0.1";
    private static final Duration HEARTBEAT_INTERVAL = Duration.ofSeconds(5);
    private static final Duration HEARTBEAT_TIMEOUT = Duration.ofSeconds(15);
    private static final Duration COMMAND_TIMEOUT = Duration.ofSeconds(10);

    public enum GatewayType {
        PLATFORM_THREADS,
        VIRTUAL_THREADS,
        NIO
    }

    private record RunningGateway(
            AutoCloseable closeable,
            java.util.function.Supplier<GatewayStatsSnapshot> statsSupplier,
            AtomicReference<Throwable> startupError
    ) {
    }

    public BenchmarkResult runSingleBenchmark(
            GatewayType gatewayType,
            int port,
            int deviceCount,
            Duration measureDuration
    ) throws Exception {

        GatewayConfig config = new GatewayConfig(
                port,
                HEARTBEAT_INTERVAL,
                HEARTBEAT_TIMEOUT,
                COMMAND_TIMEOUT
        );

        int maxConnections = Math.max(500, deviceCount + 50);
        RunningGateway runningGateway = startGateway(gatewayType, config, maxConnections);

        Thread.sleep(600L);

        if (runningGateway.startupError().get() != null) {
            runningGateway.closeable().close();
            throw new IllegalStateException(
                    "Failed to start gateway " + gatewayType,
                    runningGateway.startupError().get()
            );
        }

        DeviceSimulator simulator = new DeviceSimulator(HOST, port, deviceCount);

        long startTimeMs = System.currentTimeMillis();
        simulator.start();

        Thread.sleep(measureDuration.toMillis());

        GatewayStatsSnapshot snapshot = runningGateway.statsSupplier().get();
        long elapsedMs = System.currentTimeMillis() - startTimeMs;

        simulator.stop();
        Thread.sleep(300L);
        runningGateway.closeable().close();

        return new BenchmarkResult(
                gatewayType.name(),
                deviceCount,
                elapsedMs,
                snapshot.totalAccepted(),
                snapshot.currentlyActive(),
                snapshot.messagesReceived(),
                snapshot.messagesSent(),
                snapshot.disconnectedDevices(),
                snapshot.protocolErrors()
        );
    }

    private RunningGateway startGateway(
            GatewayType gatewayType,
            GatewayConfig config,
            int maxConnections
    ) {
        AtomicReference<Throwable> startupError = new AtomicReference<>();

        return switch (gatewayType) {
            case PLATFORM_THREADS -> {
                PlatformThreadsGateway gateway = new PlatformThreadsGateway(config, maxConnections);
                Thread.ofPlatform()
                        .name("bench-platform-gateway")
                        .daemon(true)
                        .start(() -> {
                            try {
gateway.start();
                            } catch (Throwable t) {
                                startupError.set(t);
                            }
                        });
                yield new RunningGateway(gateway, gateway::getStatsSnapshot, startupError);
            }
            case VIRTUAL_THREADS -> {
                VirtualThreadsGateway gateway = new VirtualThreadsGateway(config, maxConnections);
                Thread.ofPlatform()
                        .name("bench-virtual-gateway")
                        .daemon(true)
                        .start(() -> {
                            try {
                                gateway.start();
                            } catch (Throwable t) {
                                startupError.set(t);
                            }
                        });
                yield new RunningGateway(gateway, gateway::getStatsSnapshot, startupError);
            }
            case NIO -> {
                DeviceRegistry registry = new DeviceRegistry();
                GatewayStats stats = new GatewayStats();
                MessagePayloadMapper payloadMapper = new MessagePayloadMapper();
                NioGatewayServer nioServer = new NioGatewayServer(config, registry, stats, payloadMapper);
                Thread.ofPlatform()
                        .name("bench-nio-gateway")
                        .daemon(true)
                        .start(() -> {
                            try {
                                nioServer.start();
                            } catch (Throwable t) {
                                startupError.set(t);
                            }
                        });
                yield new RunningGateway(nioServer, stats::snapshot, startupError);
            }
        };
    }
}
