package com.urtaav.dto;

import com.urtaav.domain.Sueldo;
import lombok.Data;


import java.math.BigDecimal;
import java.time.LocalDate;


@Data
public class SalarioDto {
    private String numeroEmpleado;
    private String nombreCompleto;
    private String puesto;
    private BigDecimal salarioBase;
    private BigDecimal bonos;
    private BigDecimal deducciones;
    private LocalDate fechaPago;
    private String jobId;


    public Sueldo toSueldo() {
        BigDecimal salarioNeto = salarioBase.subtract(deducciones).add(bonos);
        return new Sueldo(numeroEmpleado, nombreCompleto, puesto, salarioBase, bonos, deducciones, salarioNeto, "Mensual", fechaPago,jobId);
    }
}