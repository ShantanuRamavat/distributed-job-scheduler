package com.jobscheduler.worker;

import com.jobscheduler.core.Backoff;
import com.jobscheduler.core.JobStore;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;

@Configuration
public class WorkerConfig {

    @Bean
    TransactionTemplate transactionTemplate(PlatformTransactionManager tm) {
        return new TransactionTemplate(tm);
    }

    @Bean
    JobStore jobStore(JdbcTemplate jdbc, TransactionTemplate tx,
                      @Value("${worker.backoff-base:1s}") Duration base,
                      @Value("${worker.backoff-cap:5m}") Duration cap) {
        return new JobStore(jdbc, tx, new Backoff(base, cap));
    }
}
