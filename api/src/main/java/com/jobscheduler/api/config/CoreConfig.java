package com.jobscheduler.api.config;

import com.jobscheduler.core.Backoff;
import com.jobscheduler.core.JobStore;
import com.jobscheduler.core.OutboxRelay;
import com.jobscheduler.core.Priority;
import com.jobscheduler.core.Reaper;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.Arrays;

@Configuration
public class CoreConfig {

    @Bean
    TransactionTemplate transactionTemplate(PlatformTransactionManager tm) {
        return new TransactionTemplate(tm);
    }

    @Bean
    Backoff backoff(SchedulerProperties props) {
        return new Backoff(props.backoffBase(), props.backoffCap());
    }

    @Bean
    JobStore jobStore(JdbcTemplate jdbc, TransactionTemplate tx, Backoff backoff) {
        return new JobStore(jdbc, tx, backoff);
    }

    @Bean
    OutboxRelay outboxRelay(JdbcTemplate jdbc, TransactionTemplate tx, KafkaTemplate<String, String> kafka, MeterRegistry registry) {
        return new OutboxRelay(jdbc, tx, kafka, registry);
    }

    @Bean
    Reaper reaper(JobStore store, SchedulerProperties props, MeterRegistry registry) {
        return new Reaper(store, props.redispatchAfter(), props.workerTimeout(), registry);
    }

    @Bean
    KafkaAdmin.NewTopics jobTopics(SchedulerProperties props) {
        return new KafkaAdmin.NewTopics(Arrays.stream(Priority.values())
                .map(p -> TopicBuilder.name(p.topic())
                        .partitions(props.topicPartitions())
                        .replicas(props.topicReplication())
                        .build())
                .toArray(NewTopic[]::new));
    }
}
