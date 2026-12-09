package com.jobscheduler.api.persistence;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import java.time.Instant;
import java.util.List;

public interface WorkerRepository extends JpaRepository<WorkerEntity, String> {

    /** Live workers plus ones that stopped or were lost recently, newest first. */
    @Query("""
            select w from WorkerEntity w
             where w.status in ('UP', 'DRAINING') or w.lastHeartbeat > :since
             order by w.startedAt desc
            """)
    List<WorkerEntity> findRecent(Instant since);
}
