package com.jobscheduler.worker.runtime;

import com.jobscheduler.core.Priority;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

/**
 * Smooth weighted round-robin over the priority topics (the nginx algorithm). With weights
 * 6:3:1, every window of 10 polls starts with HIGH 6 times, NORMAL 3 times and LOW once, spread
 * evenly, so urgent work jumps the line but LOW is never starved.
 */
public class PrioritySchedule {

    private final Map<Priority, Integer> weights;
    private final Map<Priority, Integer> current = new EnumMap<>(Priority.class);
    private final int total;

    public PrioritySchedule(int high, int normal, int low) {
        if (high < 1 || normal < 1 || low < 1) {
            throw new IllegalArgumentException("weights must be >= 1");
        }
        weights = new EnumMap<>(Map.of(Priority.HIGH, high, Priority.NORMAL, normal, Priority.LOW, low));
        total = high + normal + low;
        for (Priority p : Priority.values()) {
            current.put(p, 0);
        }
    }

    public synchronized Priority next() {
        Priority best = null;
        for (Priority p : Priority.values()) {
            int c = current.get(p) + weights.get(p);
            current.put(p, c);
            if (best == null || c > current.get(best)) {
                best = p;
            }
        }
        current.put(best, current.get(best) - total);
        return best;
    }

    /** The scheduled topic first, then the others from highest to lowest priority as fallbacks. */
    public static List<Priority> pollOrder(Priority first) {
        List<Priority> order = new ArrayList<>(3);
        order.add(first);
        for (Priority p : Priority.values()) {
            if (p != first) {
                order.add(p);
            }
        }
        return order;
    }
}
