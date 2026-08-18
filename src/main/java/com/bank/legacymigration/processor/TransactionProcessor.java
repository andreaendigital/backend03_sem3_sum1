package com.bank.legacymigration.processor;

import com.bank.legacymigration.config.DataErrorWriter;
import com.bank.legacymigration.model.DataError;
import com.bank.legacymigration.model.Transaction;
import org.springframework.batch.infrastructure.item.ItemProcessor;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;

@Component
public class TransactionProcessor implements ItemProcessor<Transaction, Transaction> {

    private final DataErrorWriter dataErrorWriter;

    public TransactionProcessor(DataErrorWriter dataErrorWriter) {
        this.dataErrorWriter = dataErrorWriter;
    }

    @Override
    public Transaction process(Transaction transaction) {

        transaction.setAnomalia(false);
        StringBuilder motivos = new StringBuilder();

        if (transaction.getMonto() == null) {
            transaction.setAnomalia(true);
            motivos.append("monto nulo; ");
        }

        if (transaction.getMonto() != null &&
                transaction.getMonto().compareTo(BigDecimal.ZERO) <= 0) {
            transaction.setAnomalia(true);
            motivos.append("monto menor o igual a 0; ");
        }

        if (transaction.getTipo() == null ||
                (!transaction.getTipo().equalsIgnoreCase("credito")
                && !transaction.getTipo().equalsIgnoreCase("debito"))) {
            transaction.setAnomalia(true);
            motivos.append("tipo inválido (debe ser credito o debito); ");
        }

        if (transaction.getFecha() == null) {
            transaction.setAnomalia(true);
            motivos.append("fecha nula; ");
        }

        if (transaction.isAnomalia()) {
            dataErrorWriter.save(new DataError(
                    "dailyTransactionJob",
                    transaction.toString(),
                    motivos.toString().trim()
            ));
        }

        return transaction;
    }
}