package com.networkmonitoring.performance;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

public class PerformanceTestMain {

    private static final int BASE_PORT = 9200;
    private static final Duration DEFAULT_MEASURE_DURATION = Duration.ofSeconds(15);
    private static final int[] DEFAULT_DEVICE_COUNTS = {10, 50, 100};

    public static void main(String[] args) throws Exception {
        Duration measureDuration = args.length >= 1
                ? Duration.ofSeconds(Long.parseLong(args[0]))
                : DEFAULT_MEASURE_DURATION;

        GatewayBenchmarkRunner runner = new GatewayBenchmarkRunner();
        List<BenchmarkResult> results = new ArrayList<>();

        int currentPort = BASE_PORT;
        for (int deviceCount : DEFAULT_DEVICE_COUNTS) {
            for (GatewayBenchmarkRunner.GatewayType type : GatewayBenchmarkRunner.GatewayType.values()) {
                System.out.printf(
                        Locale.ROOT,
                        "Running benchmark -> Gateway: %s | Devices: %d | Port: %d | Duration: %ds%n",
                        type.name(),
                        deviceCount,
                        currentPort,
                        measureDuration.toSeconds()
                );

                BenchmarkResult result = runner.runSingleBenchmark(
                        type,
                        currentPort++,
                        deviceCount,
                        measureDuration
                );
                results.add(result);

                Thread.sleep(1000L);
            }
        }

        printSummary(results);
        writeCsv(Path.of("performance-tests/benchmark-results.csv"), results);
    }

    private static void printSummary(List<BenchmarkResult> results) {
        System.out.println("\n=== BENCHMARK RESULTS SUMMARY ===");
        System.out.printf(
                Locale.ROOT,
                "%-18s | %-8s | %-10s | %-10s | %-10s | %-12s | %-8s%n",
                "GATEWAY", "DEVICES", "ACCEPTED", "MSG_RECV", "MSG_SENT", "MSG/SEC", "ERRORS"
        );
        System.out.println("-----------------------------------------------------------------------------------------");
        for (BenchmarkResult r : results) {
            System.out.printf(
                    Locale.ROOT,
                    "%-18s | %-8d | %-10d | %-10d | %-10d | %-12.2f | %-8d%n",
                    r.gatewayName(),
                    r.deviceCount(),
                    r.totalAccepted(),
                    r.messagesReceived(),
                    r.messagesSent(),
                    r.throughputMessagesPerSec(),
                    r.protocolErrors()
            );
        }
    }

    private static void writeCsv(Path outputPath, List<BenchmarkResult> results) {
        try {
            if (outputPath.getParent() != null) {
                Files.createDirectories(outputPath.getParent());
            }
            try (BufferedWriter writer = Files.newBufferedWriter(outputPath, StandardCharsets.UTF_8)) {
                writer.write(BenchmarkResult.csvHeader());
                writer.newLine();
                for (BenchmarkResult r : results) {
                    writer.write(r.toCsvRow());
                    writer.newLine();
                }
            }
            System.out.println("\nSaved results to: " + outputPath.toAbsolutePath());
        } catch (IOException e) {
            System.err.println("Failed to write CSV report: " + e.getMessage());
        }
    }
}
