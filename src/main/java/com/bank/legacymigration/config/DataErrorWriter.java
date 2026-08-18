package com.bank.legacymigration.config;

import com.bank.legacymigration.model.DataError;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
public class DataErrorWriter {

    private final JdbcTemplate jdbcTemplate;

    public DataErrorWriter(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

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