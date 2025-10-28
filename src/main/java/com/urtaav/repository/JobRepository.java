package com.urtaav.repository;

import com.urtaav.domain.JobEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface JobRepository extends JpaRepository<JobEntity, String> {
    // La clave es String (el UUID del Job)
}
