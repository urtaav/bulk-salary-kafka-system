package com.urtaav.config;

import com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;


@Configuration
public class KafkaTopicConfig {
    @Bean
    public NewTopic salaryEventsTopic() {
        return new NewTopic("salary-events", 3, (short) 1);
    }

    @Bean
    public NewTopic postgresIndexingTopic() {
        return new NewTopic("pg-indexing-topic", 3, (short) 1);
    }

    @Bean
    public NewTopic elasticsearchIndexingTopic() {
        return new NewTopic("es-indexing-topic", 3, (short) 1);
    }

    @Bean
    public NewTopic importChunksTopic() {
        // Topic para chunks del import; particiones = parallel workers (ajusta)
        return new NewTopic("salary-import-chunks", 3, (short) 1);
    }

    @Bean
    public NewTopic importChunksDlqTopic() {
        return new NewTopic("salary-import-chunks-dlq", 3, (short) 1);
    }

    @Bean
    public NewTopic salaryErrorEventsTopic() {
        // Tópico para registros de sueldo individuales con errores de validación
        return new NewTopic("salary-error-events", 3, (short) 1);
    }

    @Bean
    public DefaultErrorHandler defaultErrorHandler(KafkaTemplate<?, ?> template) {

        // Configura la recuperación para enviar a salary-import-chunks-dlq
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template,
                (record, exception) -> new TopicPartition("salary-import-chunks-dlq", record.partition()));

        // CRÍTICO: Intervalo de 5 segundos, 3 reintentos.
        FixedBackOff backOff = new FixedBackOff(5000L, 3); // 5 segundos, 3 reintentos

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backOff);

        // Los errores de serialización/deserialización no se reintentan, se envían directamente al DLT.
        errorHandler.addNotRetryableExceptions(JsonProcessingException.class);

        return errorHandler;
    }
    @Bean
    public ConcurrentKafkaListenerContainerFactory<?, ?> kafkaListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<Object, Object> kafkaConsumerFactory,
            DefaultErrorHandler defaultErrorHandler) { // 🔑 ¡Inyectar el handler!

        ConcurrentKafkaListenerContainerFactory<Object, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        configurer.configure(factory, kafkaConsumerFactory);

        // Asigna explícitamente el Error Handler configurado con backoff y DLQ
        factory.setCommonErrorHandler(defaultErrorHandler);

        return factory;
    }
}
