package com.urtaav.service;

import com.urtaav.domain.JobEntity;
import com.urtaav.repository.JobRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class JobService {
    private final JobRepository jobRepository;

    /**
     * Crea un nuevo registro de Job en estado CREATED.
     */
    @Transactional
    public JobEntity createJob(String filename, String userEmail) {
        JobEntity job = new JobEntity();
        job.setId(UUID.randomUUID().toString());
        job.setFilename(filename);
        job.setUserEmail(userEmail);
        job.setStatus("CREATED");
        job.setCreatedAt(Instant.now());
        job.setUpdatedAt(Instant.now());
        return jobRepository.save(job);
    }

    /**
     * Actualiza el estado del job, manejando opcionalmente el total de registros/chunks.
     */
    @Transactional
    public void updateJobStatus(String jobId, String status, Integer totalRows, Integer totalChunks) {
        Optional<JobEntity> jobOpt = jobRepository.findById(jobId);
        if (jobOpt.isEmpty()) {
            log.warn("Job {} no encontrado para actualizar estado.", jobId);
            return;
        }
        JobEntity job = jobOpt.get();
        job.setStatus(status);
        job.setUpdatedAt(Instant.now());

        if (totalRows != null) job.setTotalRegistros(totalRows);
        if (totalChunks != null) {
            // No hay un campo totalChunks en la DB, asumiremos que totalRegistros es suficiente.
        }
        if ("FAILED".equals(status) || "COMPLETED".equals(status)) {
            job.setCompletedAt(Instant.now());
        }
        jobRepository.save(job);
    }

    /**
     * Actualiza solo el estado y un mensaje de error.
     */
    @Transactional
    public void updateJobStatus(String jobId, String status, String errorMessage) {
        updateJobStatus(jobId, status, null, null);
        jobRepository.findById(jobId).ifPresent(job -> {
            job.setErrorMessage(errorMessage);
            jobRepository.save(job);
        });
    }

    /**
     * Método ATÓMICO para actualizar el progreso (usado por ChunkWorker).
     * @param jobId ID del trabajo
     * @param processedRows Filas procesadas exitosamente en este chunk (para eventos producidos)
     * @param errors Filas con errores de DTO/producción en este chunk
     */
    @Transactional
    public void updateJobProgress(String jobId, int processedRows, int errors) {
        jobRepository.findById(jobId).ifPresent(job -> {
            job.setProcesados(job.getProcesados() + processedRows);
            job.setErrores(job.getErrores() + errors);
            job.setUpdatedAt(Instant.now());
            jobRepository.save(job);
        });
    }

    /**
     * Incrementa el contador de éxitos (usado por Kafka Stream para registros válidos).
     */
    @Transactional
    public void incrementSuccessful(String jobId) {
        jobRepository.findById(jobId).ifPresent(job -> {
            job.setExitosos(job.getExitosos() + 1);
            job.setUpdatedAt(Instant.now());
            jobRepository.save(job);
        });
    }

    /**
     * Incrementa el contador de errores (usado por Kafka Stream para registros inválidos).
     */
    @Transactional
    public void incrementErrorCount(String jobId) {
        jobRepository.findById(jobId).ifPresent(job -> {
            job.setErrores(job.getErrores() + 1);
            job.setUpdatedAt(Instant.now());
            jobRepository.save(job);
        });
    }
}
