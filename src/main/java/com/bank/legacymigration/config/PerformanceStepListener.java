package com.bank.legacymigration.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.listener.StepExecutionListener;
import org.springframework.batch.core.step.StepExecution;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * Listener de rendimiento: registra en el log cuanto demora cada Step y
 * cuantos registros leyo, escribio y salto. Esto permite evaluar el
 * rendimiento del procesamiento batch (por ejemplo, para decidir si el
 * numero de hilos o el tamano del chunk deberian ajustarse).
 */
@Component
public class PerformanceStepListener implements StepExecutionListener {

    private static final Logger log = LoggerFactory.getLogger(PerformanceStepListener.class);

    @Override
    public void beforeStep(StepExecution stepExecution) {
        log.info("[PERFORMANCE] Iniciando step '{}' a las {}",
                stepExecution.getStepName(), stepExecution.getStartTime());
    }

    @Override
    public ExitStatus afterStep(StepExecution stepExecution) {

        Duration duracion = Duration.between(
                stepExecution.getStartTime(),
                stepExecution.getEndTime() != null ? stepExecution.getEndTime() : java.time.LocalDateTime.now()
        );

        log.info("[PERFORMANCE] Step '{}' finalizado en {} ms | leidos={} | escritos={} | saltados={} | reintentos={}",
                stepExecution.getStepName(),
                duracion.toMillis(),
                stepExecution.getReadCount(),
                stepExecution.getWriteCount(),
                stepExecution.getSkipCount(),
                stepExecution.getRollbackCount());

        return stepExecution.getExitStatus();
    }
}