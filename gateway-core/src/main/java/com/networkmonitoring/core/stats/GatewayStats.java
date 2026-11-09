
package com.networkmonitoring.core.stats;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

public class GatewayStats {

    private final LongAdder totalAccepted = new LongAdder();

    private final AtomicLong currentlyActive = new AtomicLong();

    private final LongAdder messagesReceived = new LongAdder();

    private final LongAdder messagesSent = new LongAdder();

    private final LongAdder disconnectedDevices = new LongAdder();

    private final LongAdder protocolErrors = new LongAdder();

    /**
     * Called once when a new TCP connection is accepted.
     */
    public void connectionAccepted() {

        totalAccepted.increment();

        currentlyActive.incrementAndGet();
    }

    /**
     * Called once when an accepted TCP connection closes.
     *
     * @param registeredDevice true only if the connection
     *                         successfully registered a device
     */
    public void connectionClosed(boolean registeredDevice) {

        currentlyActive.updateAndGet(
                active -> Math.max(0, active - 1)
        );

        if (registeredDevice) {
            disconnectedDevices.increment();
        }
    }

    public void messageReceived() {
        messagesReceived.increment();
    }

    public void messageSent() {
        messagesSent.increment();
    }

    public void protocolError() {
        protocolErrors.increment();
    }

    /**
     * Returns a point-in-time snapshot.
     * During concurrent activity, individual counters may represent
     * slightly different instants.
     */
    public GatewayStatsSnapshot snapshot() {

        return new GatewayStatsSnapshot(
                totalAccepted.sum(),
                currentlyActive.get(),
                messagesReceived.sum(),
                messagesSent.sum(),
                disconnectedDevices.sum(),
                protocolErrors.sum()
        );
    }
}
