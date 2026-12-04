
package com.networkmonitoring.core.handler;

/**
 * Tells the networking implementation what to do after
 * processing an incoming message.
 */
public enum MessageHandlingResult {

    /**
     * Continue receiving messages on this connection.
     */
    CONTINUE,

    /**
     * Stop accepting new messages from this connection.
     *
     * If the handler queued an ERROR response, the networking
     * implementation must flush that response before closing.
     */
    CLOSE_CONNECTION

}
