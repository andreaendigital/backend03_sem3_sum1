package com.bank.legacymigration.processor;

import com.bank.legacymigration.config.DataErrorWriter;
import com.bank.legacymigration.model.AnnualStatement;
import com.bank.legacymigration.model.DataError;
import org.springframework.batch.infrastructure.item.ItemProcessor;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;

@Component
public class AnnualStatementProcessor implements ItemProcessor<AnnualStatement, AnnualStatement> {

    private final DataErrorWriter dataErrorWriter;

    public AnnualStatementProcessor(DataErrorWriter dataErrorWriter) {
        this.dataErrorWriter = dataErrorWriter;
    }

    @Override
    public AnnualStatement process(AnnualStatement statement) {

        // Validacion basica: cuenta, fecha y monto son obligatorios
        if (statement.getCuentaId() == null
                || statement.getFechaTransaccion() == null
                || statement.getMonto() == null) {

            dataErrorWriter.save(new DataError(
                    "annualStatementJob",
                    statement.toString(),
                    "datos incompletos (cuenta_id, fecha o monto nulos)"
            ));

            return null; // registro descartado por datos incompletos
        }

        // Clasificacion automatica segun el signo del monto
        if (statement.getMonto().compareTo(BigDecimal.ZERO) >= 0) {
            statement.setTransaccion("ingreso");
        } else {
            statement.setTransaccion("retiro");
        }

        if (statement.getDescripcion() == null || statement.getDescripcion().isBlank()) {
            statement.setDescripcion("Sin descripcion");
        }

        return statement;
    }
}