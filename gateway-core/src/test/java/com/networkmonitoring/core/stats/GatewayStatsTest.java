
package com.networkmonitoring.core.stats;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class GatewayStatsTest {

    @Test
    void shouldNotCountUnregisteredConnectionAsDisconnectedDevice() {

        GatewayStats stats = new GatewayStats();

        stats.connectionAccepted();

        // An accepted client disconnected without registering.
        stats.connectionClosed(false);

        GatewayStatsSnapshot snapshot = stats.snapshot();

        assertEquals(1, snapshot.totalAccepted());
        assertEquals(0, snapshot.currentlyActive());
        assertEquals(0, snapshot.disconnectedDevices());
    }

    @Test
    void shouldCountRegisteredDeviceDisconnection() {

        GatewayStats stats = new GatewayStats();

        stats.connectionAccepted();
        stats.connectionClosed(true);

        GatewayStatsSnapshot snapshot = stats.snapshot();

        assertEquals(1, snapshot.totalAccepted());
        assertEquals(0, snapshot.currentlyActive());
        assertEquals(1, snapshot.disconnectedDevices());
    }
}
