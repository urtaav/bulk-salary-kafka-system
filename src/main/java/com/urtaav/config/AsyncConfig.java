package com.urtaav.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.Executor;

@Configuration
public class AsyncConfig {

    @Bean(name = "taskExecutor")
    public Executor taskExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(5);   // número mínimo de hilos
        executor.setMaxPoolSize(10);   // máximo concurrentes
        executor.setQueueCapacity(25); // cuántos se pueden encolar
        executor.setThreadNamePrefix("ExcelWorker-");
        executor.initialize();
        return executor;
    }
}
