package com.urtaav.worker;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.urtaav.domain.Sueldo;
import com.urtaav.dto.Chunk;
import com.urtaav.dto.SalarioDto;
import com.urtaav.service.JobService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

import java.util.Map;

@Service
@Slf4j
@RequiredArgsConstructor
public class ChunkWorker {

    private ObjectMapper objectMapper;
    private final JobService jobService;
    private KafkaTemplate<String, String> kafkaTemplate;
    //private final EmailService emailService;

    @KafkaListener(topics = "salary-import-chunks", groupId = "salary-import-workers", concurrency = "${app.import.worker-concurrency:3}")
    public void handleChunk(String msg, Acknowledgment ack) {
        Chunk chunk = null;
        try {
            chunk = objectMapper.readValue(msg, Chunk.class);
            System.out.println("🧩 Procesando chunk " + chunk.getChunkIndex() + " de job " + chunk.getJobId());

            String jobKey = "job:" + chunk.getJobId();

            int errors = 0;
            int processed = 0;
            for (SalarioDto dto : chunk.getRows()) {
                try {
                    Sueldo s = dto.toSueldo();
                    s.setJobId(chunk.getJobId());
                    String sueldoJson = objectMapper.writeValueAsString(s);
                    kafkaTemplate.send("salary-events", s.getNumeroEmpleado(), sueldoJson);
                    processed++;
                } catch (Exception e) {
                    errors++;
                    log.error("Error procesando row {} del job {}: {}", dto.getNumeroEmpleado(), chunk.getJobId(), e.getMessage(), e);
                }
            }
            // 3. Actualizar el estado del Job en la DB (Transaccional)
            jobService.updateJobProgress(chunk.getJobId(), processed, errors);
            // 4. Confirmar el Chunk
            ack.acknowledge();
        } catch (JsonProcessingException jsonE) {
            // Fallo de DESERIALIZACIÓN DEL CHUNK: Poison Pill de formato.
            log.error("❌ ERROR FATAL: El chunk completo es JSON inválido. Se confirma para evitar reintentos.", jsonE);
            ack.acknowledge(); // Confirma inmediatamente y descarta el chunk para que no detenga la partición.
        } catch (Exception e) {
            // Fallo crítico que ocurrió antes de la confirmación (ej. problema de red).
            // Forzamos el reintento/DLQ por el DefaultErrorHandler.
            log.error("💣 Error Crítico: Fallo en el manejo del Chunk. Reintento forzado.", e);
            throw new RuntimeException("Fallo en la ChunkWorker.", e);
        }
    }
}
