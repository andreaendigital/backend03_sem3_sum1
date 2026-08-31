package com.bank.legacymigration.config;

import org.springframework.batch.core.step.skip.SkipLimitExceededException;
import org.springframework.batch.core.step.skip.SkipPolicy;
import org.springframework.batch.infrastructure.item.file.FlatFileParseException;
import org.springframework.stereotype.Component;
import org.springframework.validation.BindException;

/**
 * Politica personalizada de tolerancia a fallos.
 *
 * Solo se saltan (skip) los errores de formato/parseo de los archivos CSV
 * (ej. una linea corrupta, un numero mal escrito, una fecha con formato invalido).
 * Cualquier otro tipo de error (ej. fallo de conexion a la base de datos,
 * error de logica de negocio no previsto) detiene el Job inmediatamente,
 * porque no es seguro simplemente "saltarlo".
 */
@Component
public class CustomSkipPolicy implements SkipPolicy {

    // Limite de errores de formato tolerados por StepExecution. Los CSV legacy
    // oficiales contienen decenas de fechas imposibles (ej. 2024-13-01), por lo
    // que se eleva a 100 para permitir procesar el dataset completo demostrando
    // resiliencia, sin dejar de fallar si la corrupcion fuese masiva/anomala.
    private static final int SKIP_LIMIT = 100;

    @Override
    public boolean shouldSkip(Throwable t, long skipCount) throws SkipLimitExceededException {

        boolean esErrorDeFormato = t instanceof FlatFileParseException
                || t instanceof BindException
                || t instanceof NumberFormatException;

        if (!esErrorDeFormato) {
            // No es un error de formato conocido: no se salta, el Job falla (fail-fast)
            return false;
        }

        if (skipCount >= SKIP_LIMIT) {
            // Se supero el limite de errores tolerados: se detiene el Job
            throw new SkipLimitExceededException(SKIP_LIMIT, t);
        }

        return true;
    }
}