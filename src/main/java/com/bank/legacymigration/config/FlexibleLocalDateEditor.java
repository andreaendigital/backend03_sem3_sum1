package com.bank.legacymigration.config;

import java.beans.PropertyEditorSupport;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.List;

/**
 * PropertyEditor tolerante para convertir texto a {@link LocalDate}.
 *
 * Los CSV oficiales de esta semana traen fechas en formatos MIXTOS:
 *   - ISO           2024-06-30
 *   - dd-MM-yyyy    03-04-2024
 *   - dd/MM/yyyy    04/05/2024
 *   - yyyy/MM/dd    2024/10/15
 * y ademas fechas IMPOSIBLES (ej. 2024-13-01, mes 13).
 *
 * El parseo por defecto (LocalDate.parse) solo acepta ISO y, ante cualquier
 * otro formato o una fecha invalida, lanza DateTimeParseException. Esa
 * excepcion NO esta cubierta por CustomSkipPolicy, por lo que tumbaria el Job
 * completo en vez de tolerar el registro.
 *
 * Este editor:
 *   1. Prueba varios formatos conocidos.
 *   2. Si el texto esta vacio, deja el valor en null (lo maneja el processor).
 *   3. Si ningun formato aplica o la fecha es imposible, lanza
 *      NumberFormatException, que SI esta en la lista de skips de
 *      CustomSkipPolicy -> el registro se salta y se audita, sin caer el Job.
 */
public class FlexibleLocalDateEditor extends PropertyEditorSupport {

    private static final List<DateTimeFormatter> FORMATOS = List.of(
            DateTimeFormatter.ofPattern("yyyy-MM-dd"),
            DateTimeFormatter.ofPattern("dd-MM-yyyy"),
            DateTimeFormatter.ofPattern("dd/MM/yyyy"),
            DateTimeFormatter.ofPattern("yyyy/MM/dd")
    );

    @Override
    public void setAsText(String text) {
        if (text == null || text.isBlank()) {
            setValue(null);
            return;
        }

        String limpio = text.trim();

        for (DateTimeFormatter formato : FORMATOS) {
            try {
                setValue(LocalDate.parse(limpio, formato));
                return;
            } catch (Exception ignored) {
                // probar el siguiente formato
            }
        }

        // Ningun formato aplico o la fecha es imposible (ej. 2024-13-01).
        // Se lanza NumberFormatException para que CustomSkipPolicy la tolere
        // (skip) en vez de detener el Job.
        throw new NumberFormatException("Fecha con formato invalido o inexistente: '" + text + "'");
    }
}
