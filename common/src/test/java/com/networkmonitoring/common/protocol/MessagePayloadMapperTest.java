
package com.networkmonitoring.common.protocol;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import com.networkmonitoring.common.message.MessageType;
import com.networkmonitoring.common.model.MetricData;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class MessagePayloadMapperTest {

    private final MessagePayloadMapper mapper =
            new MessagePayloadMapper();

    private final ObjectMapper objectMapper =
            new ObjectMapper();

    @Test
    void shouldAcceptValidMetricPayload() throws Exception {

        JsonNode payload = objectMapper.readTree("""
                {
                    "cpuUsage": 67.5,
                    "memoryUsage": 72.1,
                    "bytesReceived": 102400,
                    "bytesSent": 51200
                }
                """);

        MetricData metrics = mapper.fromPayload(
                MessageType.METRIC,
                payload,
                MetricData.class
        );

        assertEquals(67.5, metrics.cpuUsage());
        assertEquals(72.1, metrics.memoryUsage());
        assertEquals(102400, metrics.bytesReceived());
        assertEquals(51200, metrics.bytesSent());
    }

    @Test
    void shouldRejectMissingMetricFields() throws Exception {

        JsonNode payload = objectMapper.readTree("""
                {
                    "cpuUsage": 67.5
                }
                """);

        assertThrows(
                IllegalArgumentException.class,
                () -> mapper.fromPayload(
                        MessageType.METRIC,
                        payload,
                        MetricData.class
                )
        );
    }

    @Test
    void shouldRejectFractionalByteCounters() throws Exception {

        JsonNode payload = objectMapper.readTree("""
                {
                    "cpuUsage": 67.5,
                    "memoryUsage": 72.1,
                    "bytesReceived": 1024.5,
                    "bytesSent": 51200
                }
                """);

        assertThrows(
                IllegalArgumentException.class,
                () -> mapper.fromPayload(
                        MessageType.METRIC,
                        payload,
                        MetricData.class
                )
        );
    }

    @Test
    void shouldRejectCpuUsageAbove100() throws Exception {

        JsonNode payload = objectMapper.readTree("""
                {
                    "cpuUsage": 120,
                    "memoryUsage": 72.1,
                    "bytesReceived": 1024,
                    "bytesSent": 2048
                }
                """);

        assertThrows(
                IllegalArgumentException.class,
                () -> mapper.fromPayload(
                        MessageType.METRIC,
                        payload,
                        MetricData.class
                )
        );
    }
}
