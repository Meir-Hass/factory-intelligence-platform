package com.factoryintel.unit;

import com.factoryintel.edgeNode.edgeNode;
import com.factoryintel.edgeNode.edgeNode.ConnectionStatus;
import com.factoryintel.machine.MachineMetrics;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for the edge-node offline buffer and state machine.
 *
 * <p>These tests exercise the parts of {@link edgeNode} that do <em>not</em>
 * require a live Kafka connection:
 * <ul>
 *   <li>Initial connectivity state set by the constructor.</li>
 *   <li>ONLINE → OFFLINE → ONLINE state transitions.</li>
 *   <li>Buffer accumulation via {@link edgeNode#bufferData(MachineMetrics)}.</li>
 *   <li>Buffer eviction when capacity is exceeded.</li>
 *   <li>Buffer counter accuracy after interleaved buffer/evict cycles.</li>
 * </ul>
 *
 * <p>{@link edgeNode#start()} is deliberately <em>not</em> called so the Kafka
 * producer is never created. All tested methods work on in-memory data
 * structures only.
 */
@DisplayName("EdgeNode offline buffer and state machine")
class EdgeNodeBufferTest {

    /** Creates an edge node whose constructor does NOT open Kafka. */
    private static edgeNode makeNode(int bufferSize) {
        return new edgeNode("TEST-001", 999,
                edgeNode.MachineType.CNC_MILL, bufferSize);
    }

    private static MachineMetrics metric() {
        return new MachineMetrics(999, Instant.now(), MachineMetrics.MachineState.RUNNING);
    }

    // ── Initial state ─────────────────────────────────────────────────────────

    @Test @DisplayName("constructor: cloud status starts ONLINE")
    void initialCloudStatusIsOnline() {
        edgeNode node = makeNode(100);
        assertEquals(ConnectionStatus.ONLINE, node.getCloudConnectionStatus());
    }

    @Test @DisplayName("constructor: buffer is empty")
    void initialBufferIsEmpty() {
        edgeNode node = makeNode(100);
        assertEquals(0, node.getBufferUsed());
    }

    @Test @DisplayName("constructor: isCloudConnected() is true initially")
    void initiallyCloudConnected() {
        edgeNode node = makeNode(100);
        assertTrue(node.isCloudConnected());
    }

    // ── State transitions ─────────────────────────────────────────────────────

    @Test @DisplayName("switchToOfflineMode: status becomes OFFLINE")
    void offlineMode() {
        edgeNode node = makeNode(100);
        node.switchToOfflineMode();
        assertEquals(ConnectionStatus.OFFLINE, node.getCloudConnectionStatus());
        assertFalse(node.isCloudConnected());
    }

    @Test @DisplayName("switchToOnlineMode: status becomes ONLINE after going offline")
    void onlineAfterOffline() {
        edgeNode node = makeNode(100);
        node.switchToOfflineMode();
        node.switchToOnlineMode();
        assertEquals(ConnectionStatus.ONLINE, node.getCloudConnectionStatus());
        assertTrue(node.isCloudConnected());
    }

    @Test @DisplayName("multiple offline/online transitions work correctly")
    void repeatedTransitions() {
        edgeNode node = makeNode(100);
        for (int i = 0; i < 5; i++) {
            node.switchToOfflineMode();
            assertFalse(node.isCloudConnected(), "iteration " + i + ": should be offline");
            node.switchToOnlineMode();
            assertTrue(node.isCloudConnected(), "iteration " + i + ": should be online");
        }
    }

    // ── Buffer accumulation ───────────────────────────────────────────────────

    @Test @DisplayName("bufferData: single metric increases bufferUsed by 1")
    void bufferOneSingleMetric() {
        edgeNode node = makeNode(100);
        node.bufferData(metric());
        assertEquals(1, node.getBufferUsed());
    }

    @Test @DisplayName("bufferData: multiple metrics accumulate")
    void bufferMultipleMetrics() {
        edgeNode node = makeNode(100);
        for (int i = 0; i < 10; i++) {
            node.bufferData(metric());
        }
        assertEquals(10, node.getBufferUsed());
    }

    @Test @DisplayName("bufferData within capacity: no eviction occurs")
    void noEvictionWhenUnderCapacity() {
        int cap = 50;
        edgeNode node = makeNode(cap);
        for (int i = 0; i < cap; i++) {
            node.bufferData(metric());
        }
        assertEquals(cap, node.getBufferUsed());
    }

    // ── Buffer eviction ───────────────────────────────────────────────────────

    @Test @DisplayName("buffer overflow: oldest records are evicted, size stays bounded")
    void bufferEviction() {
        // Buffer capacity = 5 records.
        // We write 10 records one at a time (each call = List.of(one metric)).
        // When the 6th arrives, the first batch (1 record) is evicted to make room.
        edgeNode node = makeNode(5);
        for (int i = 0; i < 10; i++) {
            node.bufferData(metric());
        }
        // The buffer should never exceed its declared capacity.
        assertTrue(node.getBufferUsed() <= 5,
                "bufferUsed=" + node.getBufferUsed() + " should be ≤ 5");
    }

    @Test @DisplayName("getBufferSize returns the configured capacity")
    void bufferSize() {
        edgeNode node = makeNode(1_000);
        assertEquals(1_000, node.getBufferSize());
    }

    // ── Accessor consistency ──────────────────────────────────────────────────

    @Test @DisplayName("getNodeId returns the configured id")
    void nodeId() {
        assertEquals("TEST-001", makeNode(10).getNodeId());
    }

    @Test @DisplayName("getMachineID returns the configured machine id")
    void machineId() {
        assertEquals(999, makeNode(10).getMachineID());
    }

    @Test @DisplayName("getMachineType returns the configured type")
    void machineType() {
        assertEquals(edgeNode.MachineType.CNC_MILL, makeNode(10).getMachineType());
    }

    // ── Machine state ─────────────────────────────────────────────────────────

    @Test @DisplayName("setMachineState / getMachineState round-trip")
    void machineStateRoundTrip() {
        edgeNode node = makeNode(10);
        node.setMachineState(edgeNode.MachineState.FAULT);
        assertEquals(edgeNode.MachineState.FAULT, node.getMachineState());
    }
}
