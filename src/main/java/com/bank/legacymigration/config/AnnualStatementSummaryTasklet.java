package com.bank.legacymigration.config;

import org.springframework.batch.core.scope.context.ChunkContext;
import org.springframework.batch.core.step.StepContribution;
import org.springframework.batch.core.step.tasklet.Tasklet;
import org.springframework.batch.infrastructure.repeat.RepeatStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
public class AnnualStatementSummaryTasklet implements Tasklet {

    private final JdbcTemplate jdbcTemplate;

    public AnnualStatementSummaryTasklet(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public RepeatStatus execute(StepContribution contribution, ChunkContext chunkContext) {

        jdbcTemplate.update("""
                INSERT INTO annual_statement_summary
                (
                    cuenta_id,
                    total_movimientos,
                    total_ingresos,
                    total_retiros,
                    saldo_neto_anual
                )
                SELECT
                    cuenta_id,
                    COUNT(*) AS total_movimientos,
                    SUM(CASE WHEN monto >= 0 THEN monto ELSE 0 END) AS total_ingresos,
                    SUM(CASE WHEN monto < 0 THEN monto ELSE 0 END) AS total_retiros,
                    SUM(monto) AS saldo_neto_anual
                FROM annual_statements
                GROUP BY cuenta_id
                ON DUPLICATE KEY UPDATE
                    total_movimientos = VALUES(total_movimientos),
                    total_ingresos = VALUES(total_ingresos),
                    total_retiros = VALUES(total_retiros),
                    saldo_neto_anual = VALUES(saldo_neto_anual)
                """);

        return RepeatStatus.FINISHED;
    }
}