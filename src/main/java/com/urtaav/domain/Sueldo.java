package com.urtaav.domain;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDate;

@Entity
@Table(name = "sueldos")
@Data
@NoArgsConstructor
@AllArgsConstructor
public class Sueldo {
    @Id
    private String numeroEmpleado;
    private String nombreCompleto;
    private String puesto;
    private BigDecimal salarioBase;
    private BigDecimal bonos;
    private BigDecimal deducciones;
    private BigDecimal salarioNeto;
    private String periodoPago;
    private LocalDate fechaPago;
    String jobId;
}
