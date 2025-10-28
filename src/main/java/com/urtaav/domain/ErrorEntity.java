package com.urtaav.domain;

import jakarta.persistence.*;
import java.time.Instant;
import lombok.*;

@Entity
@Table(name = "importacion_errores")
@Data
@NoArgsConstructor
@AllArgsConstructor
public class ErrorEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id; // BIGSERIAL Primary Key

    @Column(name = "job_id", length = 36, nullable = false)
    private String jobId;

    // Aunque no lo estamos rastreando en el ChunkWorker, es bueno tener el campo
    @Column(name = "row_number")
    private Integer rowNumber;

    @Column(name = "numero_empleado", length = 50)
    private String numeroEmpleado;

    @Column(name = "error_message", nullable = false)
    private String errorMessage;

    // Utiliza JSONB para almacenar los datos crudos del registro fallido
    @Column(name = "raw_data", columnDefinition = "jsonb")
    private String rawData;

    @Column(name = "created_at", updatable = false)
    private Instant createdAt = Instant.now();

    // Nota: Necesitas la entidad Sueldo para la tabla 'sueldos' si la vas a usar con JPA.
}