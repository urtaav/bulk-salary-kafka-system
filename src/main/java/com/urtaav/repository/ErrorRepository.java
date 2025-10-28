package com.urtaav.repository;

import com.urtaav.domain.ErrorEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface ErrorRepository extends JpaRepository<ErrorEntity, Long> {
    // La clave es Long (el BIGSERIAL ID)
}