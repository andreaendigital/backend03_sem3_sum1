package com.bank.legacymigration.processor;

import com.bank.legacymigration.config.DataErrorWriter;
import com.bank.legacymigration.model.DataError;
import com.bank.legacymigration.model.Interest;
import org.springframework.batch.infrastructure.item.ItemProcessor;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;

@Component
public class InterestProcessor implements ItemProcessor<Interest, Interest> {

    // Tasas mensuales aplicadas segun el tipo de cuenta
    private static final BigDecimal TASA_AHORRO = new BigDecimal("0.005");   // 0.5%
    private static final BigDecimal TASA_PRESTAMO = new BigDecimal("0.015"); // 1.5%

    private final DataErrorWriter dataErrorWriter;

    public InterestProcessor(DataErrorWriter dataErrorWriter) {
        this.dataErrorWriter = dataErrorWriter;
    }

    @Override
    public Interest process(Interest interest) {

        StringBuilder motivos = new StringBuilder();

        if (interest.getSaldo() == null || interest.getSaldo().compareTo(BigDecimal.ZERO) < 0) {
            motivos.append("saldo nulo o negativo; ");
        }

        if (interest.getEdad() == null || interest.getEdad() < 18) {
            motivos.append("edad nula o menor a 18; ");
        }

        if (interest.getTipo() == null ||
                (!interest.getTipo().equalsIgnoreCase("ahorro")
                        && !interest.getTipo().equalsIgnoreCase("prestamo"))) {
            motivos.append("tipo invalido (debe ser ahorro o prestamo); ");
        }

        boolean valido = motivos.isEmpty();

        if (!valido) {
            dataErrorWriter.save(new DataError(
                    "monthlyInterestJob",
                    interest.toString(),
                    motivos.toString().trim()
            ));

            interest.setInteresCalculado(BigDecimal.ZERO);
            interest.setSaldoFinal(interest.getSaldo() != null ? interest.getSaldo() : BigDecimal.ZERO);
            return interest;
        }

        BigDecimal tasa = interest.getTipo().equalsIgnoreCase("ahorro")
                ? TASA_AHORRO
                : TASA_PRESTAMO;

        BigDecimal interesCalculado = interest.getSaldo()
                .multiply(tasa)
                .setScale(2, RoundingMode.HALF_UP);

        BigDecimal saldoFinal = interest.getSaldo().add(interesCalculado);

        interest.setInteresCalculado(interesCalculado);
        interest.setSaldoFinal(saldoFinal.setScale(2, RoundingMode.HALF_UP));

        return interest;
    }
}