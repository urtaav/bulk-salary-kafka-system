package com.urtaav.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.urtaav.domain.JobEntity;
import com.urtaav.domain.Sueldo;
import com.urtaav.dto.Chunk;
import com.urtaav.service.ExcelChunkerService;
import com.urtaav.service.JobService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

@RestController
@RequestMapping("/api/import")
@RequiredArgsConstructor
@Slf4j
public class ImportController {
      private final JobService jobService;
     private final ExcelChunkerService excelChunkerService;
     private final KafkaTemplate<String, String> kafkaTemplate;
     private final ObjectMapper objectMapper;

    @Qualifier("taskExecutor")
    private final Executor taskExecutor;
    // ID del Tópico de Chunks
    private static final String CHUNK_TOPIC = "salary-import-chunks";

    @PostMapping("/excel")
    public ResponseEntity<Map<String, String>> uploadExcel(@RequestParam("file") MultipartFile file,
                                                           @RequestParam String userEmail) throws Exception {

        // 1. VALIDACIÓN Y CREACIÓN DE JOB EN DB
        if (file.isEmpty() || !file.getOriginalFilename().endsWith(".xlsx")) {
            return ResponseEntity.badRequest().body(Map.of("error", "Archivo inválido."));
        }

        // Crear Job en la base de datos (fuente de verdad del estado)
        JobEntity job = jobService.createJob(file.getOriginalFilename(), userEmail);
        String jobId = job.getId();

        // 2. CREACIÓN DE ARCHIVO TEMPORAL
        Path tmp = Files.createTempFile("import-" + jobId, ".xlsx");
        Files.copy(file.getInputStream(), tmp, StandardCopyOption.REPLACE_EXISTING);

        // 3. EJECUCIÓN ASÍNCRONA (NO BLOQUEA LA API)
        CompletableFuture.runAsync(() -> {
            try {
                // a. Dividir el archivo en Chunks
                List<Chunk> chunks = excelChunkerService.chunkFile(tmp.toFile(), 500); // 500 filas por chunk

                // b. Actualizar DB con el tamaño del Job
                jobService.updateJobStatus(jobId, "ENQUEUED", chunks.stream().mapToInt(c -> c.getRows().size()).sum(), chunks.size());

                // c. Enviar chunks a Kafka
                for (int i = 0; i < chunks.size(); i++) {
                    Chunk c = chunks.get(i);
                    c.setJobId(jobId);
                    c.setChunkIndex(i);
                    c.setTotalChunks(chunks.size());

                    String payload = objectMapper.writeValueAsString(c);
                    // Usar jobId como clave para mantener la ordenación de los chunks
                    kafkaTemplate.send(CHUNK_TOPIC, jobId, payload).get(5, TimeUnit.SECONDS);
                }
                jobService.updateJobStatus(jobId, "SENT_TO_KAFKA", (String) null); //

            } catch (Exception e) {
                log.error("Fallo al procesar archivo para Job {}: {}", jobId, e.getMessage());
                jobService.updateJobStatus(jobId, "FAILED", e.getMessage());
            } finally {
                try { Files.deleteIfExists(tmp); } catch (Exception ignored) {}
            }
        }, taskExecutor);

        return ResponseEntity.accepted().body(Map.of("jobId", jobId, "status", "ENQUEUED"));
    }
}
