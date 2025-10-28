package com.urtaav.stream;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.urtaav.domain.ErrorEntity;
import com.urtaav.domain.Sueldo;
import com.urtaav.service.JobService;
import com.urtaav.service.StorageService;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

import java.math.BigDecimal;
import java.time.LocalDate;

@Configuration
@EnableKafkaStreams
@Slf4j
@AllArgsConstructor
public class SalaryProcessorStream {
    private final JobService jobService;
    private final StorageService storageService; // Inyectamos el servicio de persistencia
    private final ObjectMapper mapper; // Para deserialización de JSON
    private final Serde<String> stringSerde = Serdes.String();

    @Bean(name = "salaryStreamProcessor")
    public KStream<String, Sueldo> salaryProcessorStream(StreamsBuilder builder) {
        log.info("🚀 Iniciando Kafka Stream para Sueldos...");

        // 1. KStream<String (numeroEmpleado), String (Sueldo JSON)>
        KStream<String, String> salaryEventsJson = builder.stream("salary-events", Consumed.with(stringSerde, stringSerde));

        // 2. Deserializar a KStream<String, Sueldo> y filtrar JSON corrupto (Poison Pill de formato)
        KStream<String, Sueldo> salaryEvents = salaryEventsJson
                .mapValues(value -> {
                    try {
                        return mapper.readValue(value, Sueldo.class);
                    } catch (Exception e) {
                        // En un ambiente real, esto se enviaría a un DLT de streams
                        log.error("❌ ERROR FATAL de Deserialización JSON. Se descarta el mensaje. Value: {}", value, e);
                        return null;
                    }
                })
                .filter((key, value) -> value != null); // Eliminar mensajes que fallaron la deserialización

        // 3. SEPARACIÓN DEL FLUJO (BRANCHING)
        KStream<String, Sueldo>[] branchedStreams = salaryEvents.branch(
                // Predicado 0: Registros Válidos para Persistencia
                (key, sueldo) -> isValid(sueldo),
                // Predicado 1: Registros con Errores de Negocio
                (key, sueldo) -> !isValid(sueldo)
        );

        // =================================================================
        // RUTA A [0]: DATOS VÁLIDOS (Persistencia Principal y Cache)
        // =================================================================
        KStream<String, Sueldo> validSalaries = branchedStreams[0];

        // 3a. Persistencia (PostgreSQL)
        validSalaries
                .peek((key, sueldo) -> log.info("Ruta Válida - Persistencia: {}", sueldo.getNumeroEmpleado()))
                .foreach((key, sueldo) -> storageService.persistToSueldos(sueldo));


        KStream<String, Sueldo> invalidSalaries = branchedStreams[1];

        invalidSalaries
                .peek((key, sueldo) -> jobService.incrementErrorCount(sueldo.getJobId()))
                .mapValues(this::createErrorEntity) // Mapea a ErrorEntity
                .foreach((key, errorEntity) -> storageService.persistToErrores(errorEntity));

        return salaryEvents;
    }

    // --- LÓGICA DE VALIDACIÓN ---
    private boolean isValid(Sueldo sueldo) {
        // Validación crucial: Salario base no puede ser nulo o negativo
        return sueldo.getSalarioBase() != null
                && sueldo.getSalarioBase().compareTo(BigDecimal.ZERO) >= 0
                && sueldo.getFechaPago() != null;
    }

    private String getValidationErrorReason(Sueldo sueldo) {
        if (sueldo.getSalarioBase() == null) return "Salario base es nulo.";
        if (sueldo.getSalarioBase().compareTo(BigDecimal.ZERO) < 0) return "Salario base es negativo.";
        if (sueldo.getFechaPago() == null) return "Fecha de pago es nula.";
        return "Otro error de validación de formato/negocio.";
    }

    private ErrorEntity createErrorEntity(Sueldo sueldo) {
        String errorReason = getValidationErrorReason(sueldo);

        ErrorEntity entity = new ErrorEntity();
        entity.setJobId(sueldo.getJobId());
        entity.setNumeroEmpleado(sueldo.getNumeroEmpleado());
        entity.setErrorMessage(errorReason);

        try {
            // Guarda el JSON original del registro fallido
            entity.setRawData(mapper.writeValueAsString(sueldo));
        } catch (JsonProcessingException e) {
            entity.setRawData("{\"error\": \"Fallo al serializar objeto Sueldo.\"}");
        }
        return entity;
    }
}