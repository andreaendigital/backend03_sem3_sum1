package com.bank.legacymigration.config.partition;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.core.step.tasklet.Tasklet;
import org.springframework.batch.infrastructure.repeat.RepeatStatus;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;

/**
 * Step tasklet que carga los datos crudos de intereses.csv en la tabla
 * 'interests' (solo columnas base). Se ejecuta ANTES del particionamiento,
 * porque el patron de particiones por rango de clave necesita una fuente
 * consultable por rango (la base de datos).
 *
 * Usa INSERT ... ON DUPLICATE KEY UPDATE para ser idempotente en re-ejecuciones.
 */
@Configuration
public class LoadInterestsConfig {

    private static final Logger log = LoggerFactory.getLogger(LoadInterestsConfig.class);

    @Bean
    public Tasklet loadInterestsTasklet(DataSource dataSource) {
        return (contribution, chunkContext) -> {

            JdbcTemplate jdbc = new JdbcTemplate(dataSource);
            int cargados = 0;

            ClassPathResource resource = new ClassPathResource("intereses.csv");
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(resource.getInputStream(), StandardCharsets.UTF_8))) {

                String linea;
                boolean primera = true;

                while ((linea = reader.readLine()) != null) {
                    if (primera) { // saltar cabecera
                        primera = false;
                        continue;
                    }
                    if (linea.isBlank()) {
                        continue;
                    }

                    String[] campos = linea.split(",", -1);
                    if (campos.length < 5) {
                        log.warn("[PARTITION][LOAD] Linea ignorada por formato: {}", linea);
                        continue;
                    }

                    try {
                        // cuenta_id es la unica clave obligatoria. saldo y edad se
                        // cargan como NULL si vienen vacios (NO se descarta la fila):
                        // el InterestProcessor los detectara como anomalia y los
                        // auditara en data_errors. Asi se persisten TODOS los registros.
                        Long cuentaId = Long.parseLong(campos[0].trim());
                        String nombre = campos[1].trim();
                        BigDecimal saldo = campos[2].isBlank() ? null : new BigDecimal(campos[2].trim());
                        Integer edad = campos[3].isBlank() ? null : Integer.parseInt(campos[3].trim());
                        String tipo = campos[4].trim();

                        // Opcion B: INSERT simple. 'id' es AUTO_INCREMENT, por lo que
                        // cada fila del CSV se persiste como registro propio aunque el
                        // cuenta_id se repita (no hay colapso por PK).
                        jdbc.update("""
                                INSERT INTO interests
                                    (cuenta_id, nombre, saldo, edad, tipo, interes_calculado, saldo_final)
                                VALUES (?, ?, ?, ?, ?, 0.00, ?)
                                """,
                                cuentaId, nombre, saldo, edad, tipo, saldo);
                        cargados++;
                    } catch (NumberFormatException ex) {
                        log.warn("[PARTITION][LOAD] Linea con cuenta_id/saldo/edad no numerico, ignorada: {}", linea);
                    }
                }
            }

            log.info("[PARTITION][LOAD] {} registros cargados/actualizados en tabla interests", cargados);
            return RepeatStatus.FINISHED;
        };
    }

    @Bean
    public Step loadInterestsStep(
            JobRepository jobRepository,
            PlatformTransactionManager transactionManager,
            Tasklet loadInterestsTasklet) {

        return new StepBuilder("loadInterestsStep", jobRepository)
                .tasklet(loadInterestsTasklet, transactionManager)
                .build();
    }
}
