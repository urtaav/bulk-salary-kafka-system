package com.urtaav.service;

import com.urtaav.domain.ErrorEntity;
import com.urtaav.domain.Sueldo;
import com.urtaav.repository.ErrorRepository;
import com.urtaav.repository.SueldoRepository;
import jakarta.transaction.Transactional;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;

@Service
@RequiredArgsConstructor
@Slf4j
public class StorageService {

    private final SueldoRepository sueldoRepository;
    private final ErrorRepository errorRepository;

    /**
     * Persiste o actualiza (UPSERT) un registro de sueldo válido en la tabla 'sueldos'.
     */
    @Transactional
    public void persistToSueldos(Sueldo sueldo) {
        // En un caso real, buscarías por numeroEmpleado + periodo_pago y actualizarías
        try {
            // Nota: Aquí iría la lógica de mapeo de Sueldo (record) a SueldoEntity (JPA)
            Sueldo entity = mapSueldoToEntity(sueldo);
            sueldoRepository.save(entity);
            log.debug("Sueldo guardado/actualizado para Empleado: {}", sueldo.getNumeroEmpleado());
        } catch (Exception e) {
            log.error("Error al guardar Sueldo en PostgreSQL para Empleado {}", sueldo.getNumeroEmpleado(), e);
            // IMPORTANTE: Un error aquí (ej. deadlock) hace que Kafka Streams falle
            // y aplique su estrategia de reintento/DLQ de Streams.
            throw new RuntimeException("Fallo en persistencia de Sueldo.", e);
        }
    }

    /**
     * Persiste un registro de error en la tabla 'importacion_errores'.
     */
    @Transactional
    public void persistToErrores(ErrorEntity errorEntity) {
        try {
            errorRepository.save(errorEntity);
            log.warn("Error de negocio guardado para Job {}.", errorEntity.getJobId());
        } catch (Exception e) {
            log.error("Error al guardar ErrorEntity en PostgreSQL.", e);
            // Si falla la persistencia de errores, el Stream falla.
            throw new RuntimeException("Fallo en persistencia de Error.", e);
        }
    }

    private Sueldo mapSueldoToEntity(Sueldo sueldoRecord) {

        // 1. Crear una nueva instancia de la Entidad JPA (Tu clase @Entity Sueldo)
        Sueldo entity = new Sueldo();

        // 2. Mapear Campos Directos
        entity.setNumeroEmpleado(sueldoRecord.getNumeroEmpleado());
        entity.setNombreCompleto(sueldoRecord.getNombreCompleto());
        entity.setPuesto(sueldoRecord.getPuesto());
        entity.setSalarioBase(sueldoRecord.getSalarioBase());
        entity.setBonos(sueldoRecord.getBonos());
        entity.setDeducciones(sueldoRecord.getDeducciones());
        entity.setFechaPago(sueldoRecord.getFechaPago());

        // 3. Mapear Campos Calculados/Derivados (Crucial para tu DB Schema)

        // Calcular Salario Neto (salarioBase + bonos - deducciones)
        BigDecimal neto = sueldoRecord.getSalarioBase()
                .add(sueldoRecord.getBonos())
                .subtract(sueldoRecord.getDeducciones());
        entity.setSalarioNeto(neto);

        // Determinar Periodo de Pago (Asumiendo que no viene del Excel y se calcula)
        // Para simplificar, asumiremos un valor constante o basado en la frecuencia de pago.
        // **Nota:** Si `periodoPago` viene en tu record, usa `sueldoRecord.getPeriodoPago()`.
        if (sueldoRecord.getPeriodoPago() != null && !sueldoRecord.getPeriodoPago().isEmpty()) {
            entity.setPeriodoPago(sueldoRecord.getPeriodoPago());
        } else {
            // Opción de fallback: podrías calcularlo basado en la fecha o usar un valor por defecto.
            entity.setPeriodoPago("MENSUAL");
        }

        return entity;
    }
}
