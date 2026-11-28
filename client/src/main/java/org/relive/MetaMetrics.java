package org.relive;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.DoubleAdder;
import java.util.concurrent.atomic.LongAdder;

/**
 * Metadata store requests of this process by operation: calls, wire attempts (retries included), failures, response
 * bytes and the capacity units the store reported. Cumulative; a reporter takes differences of snapshots.
 */
final class MetaMetrics {
    private MetaMetrics() {}

    static final class Operation {
        final LongAdder calls = new LongAdder(), attempts = new LongAdder(), failures = new LongAdder(),
                responseBytes = new LongAdder(), reported = new LongAdder();
        final DoubleAdder readUnits = new DoubleAdder(), writeUnits = new DoubleAdder(), totalUnits = new DoubleAdder();
        final Latency latency = new Latency();
    }

    private static final ConcurrentHashMap<String, Operation> OPERATIONS = new ConcurrentHashMap<>();

    static Operation operation(String name) { return OPERATIONS.computeIfAbsent(name, ignored -> new Operation()); }

    static Map<String, Object> snapshot() {
        var out = new LinkedHashMap<String, Object>();
        OPERATIONS.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(entry -> {
            var operation = entry.getValue();
            var values = new LinkedHashMap<String, Object>();
            values.put("calls", operation.calls.sum());
            values.put("attempts", operation.attempts.sum());
            values.put("failures", operation.failures.sum());
            values.put("response_bytes", operation.responseBytes.sum());
            values.put("capacity_reported", operation.reported.sum());
            values.put("read_units", operation.readUnits.sum());
            values.put("write_units", operation.writeUnits.sum());
            values.put("capacity_units", operation.totalUnits.sum());
            values.put("latency", operation.latency.fine());
            out.put(entry.getKey(), values);
        });
        return out;
    }
}
