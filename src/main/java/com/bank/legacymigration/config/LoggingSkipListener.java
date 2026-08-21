package com.bank.legacymigration.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.listener.SkipListener;
import org.springframework.stereotype.Component;

/**
 * Listener de skips: registra en el log cada vez que un registro es
 * saltado por CustomSkipPolicy (ej. una linea corrupta del CSV), indicando
 * en que etapa ocurrio (lectura, procesamiento o escritura) y el motivo.
 * Esto garantiza continuidad del proceso ante fallos, dejando trazabilidad
 * de cada anomalia que se toleró.
 */
@Component
public class LoggingSkipListener implements SkipListener<Object, Object> {

    private static final Logger log = LoggerFactory.getLogger(LoggingSkipListener.class);

    @Override
    public void onSkipInRead(Throwable t) {
        log.warn("[SKIP-LECTURA] Registro saltado al leer el CSV. Motivo: {}", t.getMessage());
    }

    @Override
    public void onSkipInProcess(Object item, Throwable t) {
        log.warn("[SKIP-PROCESO] Registro saltado al procesar: {} | Motivo: {}", item, t.getMessage());
    }

    @Override
    public void onSkipInWrite(Object item, Throwable t) {
        log.warn("[SKIP-ESCRITURA] Registro saltado al escribir en BD: {} | Motivo: {}", item, t.getMessage());
    }
}