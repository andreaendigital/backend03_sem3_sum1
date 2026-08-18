package com.bank.legacymigration.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.retry.RetryPolicy;
import org.springframework.dao.TransientDataAccessException;

import java.time.Duration;
import java.util.Set;

/**
 * Politica personalizada de reintentos (retry).
 *
 * Solo reintenta errores TRANSITORIOS de base de datos (ej. una caida momentanea
 * de la conexion, un deadlock, un timeout de red) -- nunca errores de datos
 * invalidos, ya que reintentar un dato mal formado no soluciona nada.
 *
 * Reintenta hasta 3 veces con espera creciente (backoff exponencial) entre
 * cada intento, para no saturar la base de datos si esta con problemas.
 */
@Configuration
public class RetryConfig {

    @Bean
    public RetryPolicy customRetryPolicy() {

        return RetryPolicy.builder()
                .includes(Set.of(TransientDataAccessException.class))
                .maxRetries(3)
                .delay(Duration.ofMillis(500))
                .multiplier(2.0)
                .build();
    }
}