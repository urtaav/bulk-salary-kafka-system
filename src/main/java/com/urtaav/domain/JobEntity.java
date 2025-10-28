package com.urtaav.domain;

import jakarta.persistence.*;
import java.time.Instant;
import lombok.*;

@Entity
@Table(name = "importacion_jobs")
@Data // Lombok: genera getters, setters, toString, equals y hashCode
@NoArgsConstructor
@AllArgsConstructor
public class JobEntity {

    @Id
    @Column(name = "id", length = 36)
    private String id; // UUID

    @Column(name = "filename", nullable = false)
    private String filename;

    @Column(name = "user_email", nullable = false)
    private String userEmail;

    @Column(name = "status", length = 50, nullable = false)
    private String status;

    @Column(name = "total_registros")
    private Integer totalRegistros = 0;

    @Column(name = "procesados")
    private Integer procesados = 0;

    @Column(name = "exitosos")
    private Integer exitosos = 0;

    @Column(name = "errores")
    private Integer errores = 0;

    @Column(name = "error_message")
    private String errorMessage;

    @Column(name = "created_at", updatable = false)
    private Instant createdAt = Instant.now();

    @Column(name = "updated_at")
    private Instant updatedAt = Instant.now();

    @Column(name = "completed_at")
    private Instant completedAt;
}