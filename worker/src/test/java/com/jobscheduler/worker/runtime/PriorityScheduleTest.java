package com.jobscheduler.worker.runtime;

import com.jobscheduler.core.Priority;
import org.junit.jupiter.api.Test;

import java.util.EnumMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PriorityScheduleTest {

    @Test
    void everyWindowOfTenFollowsTheWeights() {
        PrioritySchedule s = new PrioritySchedule(6, 3, 1);
        for (int window = 0; window < 100; window++) {
            Map<Priority, Integer> counts = new EnumMap<>(Priority.class);
            for (int i = 0; i < 10; i++) {
                counts.merge(s.next(), 1, Integer::sum);
            }
            assertThat(counts).containsEntry(Priority.HIGH, 6).containsEntry(Priority.NORMAL, 3).containsEntry(Priority.LOW, 1);
        }
    }

    @Test
    void highIsNeverScheduledMoreThanTwiceInARowWithDefaultWeights() {
        PrioritySchedule s = new PrioritySchedule(6, 3, 1);
        int run = 0;
        for (int i = 0; i < 1000; i++) {
            run = s.next() == Priority.HIGH ? run + 1 : 0;
            assertThat(run).isLessThanOrEqualTo(2);
        }
    }

    @Test
    void lowPriorityIsNeverStarved() {
        PrioritySchedule s = new PrioritySchedule(50, 20, 1);
        int sinceLow = 0;
        for (int i = 0; i < 10_000; i++) {
            sinceLow = s.next() == Priority.LOW ? 0 : sinceLow + 1;
            assertThat(sinceLow).isLessThan(71);
        }
    }

    @Test
    void fallbackOrderPutsScheduledTopicFirst() {
        assertThat(PrioritySchedule.pollOrder(Priority.LOW)).containsExactly(Priority.LOW, Priority.HIGH, Priority.NORMAL);
        assertThat(PrioritySchedule.pollOrder(Priority.NORMAL)).containsExactly(Priority.NORMAL, Priority.HIGH, Priority.LOW);
        assertThat(PrioritySchedule.pollOrder(Priority.HIGH)).containsExactly(Priority.HIGH, Priority.NORMAL, Priority.LOW);
    }

    @Test
    void rejectsZeroWeights() {
        assertThatThrownBy(() -> new PrioritySchedule(1, 0, 1)).isInstanceOf(IllegalArgumentException.class);
    }
}
