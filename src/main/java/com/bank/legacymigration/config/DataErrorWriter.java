package com.bank.legacymigration.config;

import com.bank.legacymigration.model.DataError;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Escritor de anomalias en la tabla de auditoria data_errors.
 *
 * CONCURRENCIA Y ATOMICIDAD (escalado por particiones):
 *
 * - {@link JdbcTemplate} es thread-safe, por lo que multiples workers de
 *   distintas particiones pueden invocar save() en paralelo sin colisionar.
 *   Cada INSERT es autonomo (no hay estado compartido mutable en esta clase).
 *
 * - El save() se ejecuta con propagacion REQUIRES_NEW: abre SIEMPRE una
 *   transaccion nueva e independiente de la transaccion de chunk del worker.
 *   Esto garantiza que el registro de la anomalia se persista de forma ATOMICA
 *   aunque el chunk que la detecto termine haciendo rollback (por un reintento
 *   fallido o por un skip). Sin REQUIRES_NEW, el INSERT de auditoria viviria
 *   dentro de la transaccion del chunk y se perderia al revertirse esta.
 *
 * - Como cada anomalia se confirma (commit) en su propia transaccion corta,
 *   el fallo o la saturacion de skips de UNA particion no corrompe ni revierte
 *   las anomalias ya auditadas por las demas particiones.
 */
@Component
public class DataErrorWriter {

    private final JdbcTemplate jdbcTemplate;

    public DataErrorWriter(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void save(DataError error) {

        jdbcTemplate.update("""
                INSERT INTO data_errors
                (proceso, registro, motivo)
                VALUES (?, ?, ?)
                """,
                error.getProceso(),
                error.getRegistro(),
                error.getMotivo()
        );
    }
}
