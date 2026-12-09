package com.jobscheduler.api.persistence;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface JobResultRepository extends JpaRepository<JobResultEntity, UUID> {
}
