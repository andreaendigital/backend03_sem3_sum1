package com.bank.legacymigration.config.partition;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.partition.Partitioner;
import org.springframework.batch.infrastructure.item.ExecutionContext;

import java.util.HashMap;
import java.util.Map;

/**
 * Particionador por rangos.
 *
 * Divide el rango total de claves [minId, maxId] en {@code gridSize} particiones
 * de tamano aproximadamente uniforme. Para cada particion escribe en su
 * {@link ExecutionContext} las claves 'start', 'end' y 'partitionName', que luego
 * el worker step (minionStep) lee mediante @StepScope y
 * {@code @Value("#{stepExecutionContext['start']}")}.
 *
 * Este es el patron manager/worker de Spring Batch: el manager (partitionStep)
 * invoca este Partitioner para generar N contextos de ejecucion, y cada worker
 * procesa unicamente el sub-rango que le fue asignado, en paralelo.
 */
public class RangePartitioner implements Partitioner {

    private static final Logger log = LoggerFactory.getLogger(RangePartitioner.class);

    private final long minId;
    private final long maxId;

    public RangePartitioner(long minId, long maxId) {
        this.minId = minId;
        this.maxId = maxId;
    }

    @Override
    public Map<String, ExecutionContext> partition(int gridSize) {

        Map<String, ExecutionContext> particiones = new HashMap<>();

        // Si no hay datos, se devuelve una unica particion vacia para que el
        // step no falle (leera un rango sin resultados).
        long total = maxId - minId + 1;
        if (total <= 0 || gridSize <= 0) {
            ExecutionContext ctx = new ExecutionContext();
            ctx.putLong("start", minId);
            ctx.putLong("end", minId - 1); // rango vacio
            ctx.putString("partitionName", "partition-0");
            particiones.put("partition-0", ctx);
            return particiones;
        }

        // Tamano base de cada particion (reparto uniforme). El resto se
        // absorbe extendiendo el limite superior de la ultima particion.
        long tamanoParticion = (long) Math.ceil((double) total / gridSize);

        long start = minId;
        int index = 0;

        while (start <= maxId) {
            long end = Math.min(start + tamanoParticion - 1, maxId);

            String nombre = "partition-" + index;

            ExecutionContext ctx = new ExecutionContext();
            ctx.putLong("start", start);
            ctx.putLong("end", end);
            ctx.putString("partitionName", nombre);

            particiones.put(nombre, ctx);

            log.info("[PARTITION] {} -> rango [{}, {}]", nombre, start, end);

            start = end + 1;
            index++;
        }

        log.info("[PARTITION] gridSize solicitado={} | particiones creadas={} | rango total=[{}, {}]",
                gridSize, particiones.size(), minId, maxId);

        return particiones;
    }
}
