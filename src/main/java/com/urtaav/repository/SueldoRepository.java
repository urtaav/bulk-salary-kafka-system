package com.urtaav.repository;

import com.urtaav.domain.Sueldo;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

public interface SueldoRepository extends JpaRepository<Sueldo, String> {
    Optional<Sueldo> findByNumeroEmpleado(String numeroEmpleado);
}