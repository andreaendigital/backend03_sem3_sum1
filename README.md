# Legacy Migration — Banco XYZ

Migración de procesos batch legacy del Banco XYZ a **Spring Batch**, como parte de la modernización de sistemas. El proyecto reescribe tres procesos históricamente ejecutados en el sistema legacy: reporte de transacciones diarias, cálculo de intereses mensuales y generación de estados de cuenta anuales.

En la **Semana 3 (Experiencia 1 — Entrega Individual)** se incorpora el escalado por **particiones** (patrón Manager/Worker) sobre el cálculo de intereses, junto con un saneamiento técnico del proyecto y una comparativa de rendimiento entre modelos de concurrencia.

Datos de origen basados en: [github.com/KariVillagran/bank_legacy_data](https://github.com/KariVillagran/bank_legacy_data)

Repositorio del proyecto Semana 2: [github.com/Catalina-cp/bank_legacymigration](https://github.com/Catalina-cp/bank_legacymigration)

Repositorio del proyecto Semana 3 - Entrega Individual: [github.com/andreaendigital/backend03_sem3_sum1](https://github.com/andreaendigital/backend03_sem3_sum1)

Autora Entrega Individual Semana 3: **Andrea Rosero**

---

## Tabla de contenidos

1. [Tecnologías](#tecnologías)
2. [Arquitectura del sistema migrado](#arquitectura-del-sistema-migrado)
3. [Estructura del proyecto](#estructura-del-proyecto)
4. [Los 3 procesos (Jobs)](#los-3-procesos-jobs)
5. [Escalado por particiones — patrón Manager/Worker](#escalado-por-particiones--patrón-managerworker)
6. [Justificación técnica del ajuste de HikariCP](#justificación-técnica-del-ajuste-de-hikaricp)
7. [Políticas de resiliencia y manejo de errores](#políticas-de-resiliencia-y-manejo-de-errores)
8. [Comparativa de rendimiento](#comparativa-de-rendimiento)
9. [Cómo ejecutar el proyecto](#cómo-ejecutar-el-proyecto)
10. [Empaquetado del entregable](#empaquetado-del-entregable)
11. [Notas técnicas](#notas-técnicas)

---

## Tecnologías

- **Java 17**
- **Spring Boot 4.1.0**
- **Spring Batch 6.0.4**
- **MySQL / MariaDB** (base de datos relacional)
- **HikariCP** (pool de conexiones)
- **Maven** (gestión de dependencias)

---

## Arquitectura del sistema migrado

El sistema migra tres procesos batch del mainframe legacy a Spring Batch, siguiendo el patrón clásico **Reader → Processor → Writer** organizado en chunks. Sobre esa base se implementan dos modelos de concurrencia comparables:

- **Modelo multihilo (Semana 2)**: cada Step procesa sus chunks en paralelo mediante un `AsyncTaskExecutor` de pool fijo. Un solo `ItemReader` alimenta a varios hilos.
- **Modelo particionado (Semana 3)**: patrón **Manager/Worker**. Un step *manager* divide la carga en N particiones disjuntas y delega cada una a un *worker* que se ejecuta en su propio hilo, con su propio `ItemReader` acotado a un rango de datos.

### Patrón Manager/Worker (particionamiento)

```
                    ┌─────────────────────────────────────┐
                    │   partitionInterestManagerStep       │
                    │            (MANAGER)                 │
                    │                                      │
                    │   RangePartitioner.partition(N)      │
                    │   divide id [min..max] en N          │
                    └──────────────┬───────────────────────┘
                                   │  genera N ExecutionContext
                                   │  {start, end, partitionName}
              ┌────────────────────┼────────────────────┐
              ▼                    ▼                    ▼
     ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐
     │  minionStep     │  │  minionStep     │  │  minionStep     │
     │  partition-0    │  │  partition-1    │  │  partition-2    │
     │ (WORKER hilo 1) │  │ (WORKER hilo 2) │  │ (WORKER hilo 3) │
     │                 │  │                 │  │                 │
     │ Reader @StepScope  │ Reader @StepScope  │ Reader @StepScope
     │ WHERE id        │  │ WHERE id        │  │ WHERE id        │
     │ BETWEEN 1-334   │  │ BETWEEN 335-668 │  │ BETWEEN 669-1000│
     │  → Processor    │  │  → Processor    │  │  → Processor    │
     │  → Writer (UPD) │  │  → Writer (UPD) │  │  → Writer (UPD) │
     └─────────────────┘  └─────────────────┘  └─────────────────┘
       TaskExecutorPartitionHandler orquesta la ejecución paralela
```

- **Manager** (`partitionInterestManagerStep`): invoca el `RangePartitioner`, que reparte el rango de `id` (clave subrogada única) en N sub-rangos uniformes y escribe `start`/`end`/`partitionName` en el `ExecutionContext` de cada partición.
- **Worker** (`minionStep`): step normal Reader→Processor→Writer. Su reader es `@StepScope` y lee el rango de la partición activa con `@Value("#{stepExecutionContext['start']}")`.
- **PartitionHandler** (`TaskExecutorPartitionHandler`): lanza los workers en paralelo sobre el `partitionTaskExecutor`, con `gridSize` parametrizable.

Como las particiones operan sobre rangos **disjuntos** de `id`, no hay solapamiento de filas ni contención entre workers. Se particiona por `id` (no por `cuenta_id`) porque el CSV trae `cuenta_id` duplicado; ver [Opción B](#nota-opción-b-clave-subrogada) en Notas técnicas.

---

## Estructura del proyecto

```
src/main/java/com/bank/legacymigration/
├── config/
│   ├── BatchConfig.java                  # Los 3 Jobs multihilo (Semana 2): Steps, Readers, Writers
│   ├── JobRunner.java                    # Ejecuta los 3 Jobs multihilo en secuencia (JobOperator)
│   ├── DataErrorWriter.java              # Guarda anomalías en data_errors (REQUIRES_NEW, thread-safe)
│   ├── AnnualStatementSummaryTasklet.java# Resumen anual por cuenta (SQL GROUP BY)
│   ├── CustomSkipPolicy.java             # Política de skip (por StepExecution → aislada por partición)
│   ├── RetryConfig.java                  # Política de retry con backoff exponencial
│   ├── TaskExecutorConfig.java           # Pool multihilo (3) + pool de particiones (= gridSize)
│   ├── PerformanceStepListener.java      # Métricas por Step/partición (tiempo, hilo, leídos, skips)
│   ├── LoggingSkipListener.java          # Traza de cada registro saltado
│   ├── FlexibleLocalDateEditor.java      # Parseo tolerante de fechas en formatos mixtos
│   └── partition/                        # ── ESCALADO POR PARTICIONES (Semana 3) ──
│       ├── RangePartitioner.java         # Divide cuenta_id en N particiones por rango
│       ├── LoadInterestsConfig.java      # Carga previa del CSV a la tabla interests
│       ├── PartitionedInterestJobConfig.java # Manager step, worker (minionStep), PartitionHandler
│       └── PartitionJobRunner.java       # Runner opcional del Job particionado (comparación aislada)
├── model/
│   ├── Transaction.java
│   ├── Interest.java
│   ├── AnnualStatement.java
│   └── DataError.java
└── processor/
    ├── TransactionProcessor.java
    ├── InterestProcessor.java
    └── AnnualStatementProcessor.java

src/main/resources/
├── application.properties
├── schema.sql
├── transacciones.csv
├── intereses.csv
└── cuentas_anuales.csv
```

---

## Los 3 procesos (Jobs)

### 1. `dailyTransactionJob` — Reporte de Transacciones Diarias

Lee `transacciones.csv`, valida cada registro y detecta anomalías (monto nulo, monto ≤ 0, tipo inválido, fecha nula). Agrega los resultados por día en la tabla `daily_transaction_summary` (total de transacciones, créditos, débitos y anomalías).

### 2. `monthlyInterestJob` — Cálculo de Intereses Mensuales

Lee `intereses.csv` y aplica una tasa mensual según el tipo de cuenta:

| Tipo de cuenta | Tasa mensual |
|---|---|
| Ahorro | 0.5% |
| Préstamo | 1.5% |

> Estas tasas fueron definidas por el equipo del proyecto, ya que el enunciado no especificaba valores concretos.

Calcula `interes_calculado` y `saldo_final` por cuenta y los guarda en la tabla `interests`. Registros con saldo negativo, edad menor a 18 o tipo distinto de "ahorro"/"prestamo" se marcan como inválidos (interés en 0) y quedan registrados en `data_errors`.

### 3. `annualStatementJob` — Generación de Estados de Cuenta Anuales

Lee `cuentas_anuales.csv` y ejecuta dos steps en secuencia:

1. **Detalle** (`annualStatementDetailStep`): guarda cada movimiento en `annual_statements`, clasificándolo automáticamente como `ingreso` o `retiro` según el signo del monto.
2. **Resumen** (`annualStatementSummaryStep`): agrega los movimientos por cuenta en `annual_statement_summary` mediante una consulta SQL `GROUP BY`.

Registros con `cuenta_id`, fecha o monto nulos se descartan y quedan registrados en `data_errors`.

### 4. `partitionedInterestJob` — Intereses con particiones (Semana 3)

Versión particionada del cálculo de intereses, ejecutable de forma **aislada** para comparar contra el modelo multihilo. Ejecuta dos steps:

1. `loadInterestsStep`: carga `intereses.csv` a la tabla `interests` (prerequisito, porque el particionamiento por rango de clave necesita una fuente consultable por rango).
2. `partitionInterestManagerStep`: manager que reparte el rango de `cuenta_id` en `gridSize` particiones y lanza los workers (`minionStep`) en paralelo.

---

## Escalado por particiones — patrón Manager/Worker

### `RangePartitioner`

Divide el rango total `[minId, maxId]` de `id` (clave subrogada única) en `gridSize` particiones de tamaño uniforme. Para cada partición escribe en su `ExecutionContext`:

```java
ctx.putLong("start", start);
ctx.putLong("end", end);
ctx.putString("partitionName", "partition-" + index);
```

### Worker `minionStep` con lectura por partición (`@StepScope`)

```java
@Bean
@StepScope
public JdbcPagingItemReader<Interest> partitionInterestReader(
        DataSource dataSource,
        @Value("#{stepExecutionContext['start']}") Long start,
        @Value("#{stepExecutionContext['end']}") Long end,
        @Value("#{stepExecutionContext['partitionName']}") String partitionName) {
    // SELECT ... FROM interests WHERE id BETWEEN :start AND :end
}
```

`@StepScope` crea **una instancia del reader por partición**, inyectando el rango de esa partición. Así cada worker lee solo su sub-conjunto de datos.

### `gridSize` parametrizable

El número de particiones se configura por propiedad (o variable de entorno / `jobParameter`):

```properties
batch.partition.grid-size=${GRID_SIZE:4}
```

El `TaskExecutorPartitionHandler` y el pool de hilos de particiones se dimensionan con ese mismo valor.

---

## Justificación técnica del ajuste de HikariCP

El pool de conexiones **debe escalar con la concurrencia**, o se convierte en el cuello de botella real (los workers quedan bloqueados esperando una conexión libre en vez de trabajar en paralelo).

En el modelo particionado cada worker necesita **al menos una conexión propia** para su `JdbcPagingItemReader` y su writer. Además, el registro de anomalías (`DataErrorWriter`) usa transacciones `REQUIRES_NEW`, que toman una conexión adicional mientras la transacción del chunk sigue abierta. Por eso el pool se dimensiona para cubrir el `gridSize` más un margen:

```properties
# El pool cubre gridSize + margen (JobRepository, step manager y auditoría REQUIRES_NEW).
# Valor por defecto 8 (cubre gridSize=5 optimizado + 3 de margen). Sobrescribible por
# variable de entorno HIKARI_POOL_SIZE.
spring.datasource.hikari.maximum-pool-size=${HIKARI_POOL_SIZE:8}
spring.datasource.hikari.minimum-idle=2
spring.datasource.hikari.connection-timeout=30000
spring.datasource.hikari.idle-timeout=60000
```

Criterio del dimensionamiento (`gridSize + 2` como mínimo):

| Concepto | Conexiones |
|---|---|
| 1 por cada worker de partición | `gridSize` |
| JobRepository de Spring Batch (metadata) | +1 |
| Step manager / margen para auditoría `REQUIRES_NEW` | +1 |
| **Total mínimo** | **`gridSize + 2`** |

> Nota de implementación: se optó por un valor entero parametrizable (`HIKARI_POOL_SIZE`, default 8) en lugar de una expresión SpEL sobre `grid-size`, porque las propiedades de binding de Spring Boot **no evalúan** expresiones `#{...}` (se interpretan como literal y fallan el arranque). El default 8 cubre holgadamente hasta gridSize=5.

- **Muy pocas conexiones** → los workers se serializan esperando el pool: se pierde el beneficio del particionamiento.
- **Demasiadas conexiones** → se satura la BD con conexiones ociosas y aumenta la contención en el servidor.

Mantener el pool ≥ `gridSize + 2` asegura tantas conexiones como paralelismo real, ni más ni menos.

---

## Políticas de resiliencia y manejo de errores

### Validación de negocio + auditoría en `data_errors`

Cada processor valida los datos y, ante un registro inválido, aplica la regla de negocio (marcar anomalía / interés en 0 / descartar) **y** guarda un detalle en `data_errors` (proceso, registro, motivo). Esto permite auditar qué falló y por qué sin detener el Job.

**Atomicidad bajo concurrencia**: `DataErrorWriter.save()` usa `@Transactional(propagation = REQUIRES_NEW)`. Cada anomalía se confirma en su **propia transacción independiente**, de modo que:
- Persiste aunque el chunk que la detectó haga rollback (por un reintento fallido).
- El fallo de una partición no revierte ni corrompe las anomalías ya auditadas por las demás.
- `JdbcTemplate` es thread-safe → múltiples workers escriben en paralelo sin colisión.

### Skip Policy — `CustomSkipPolicy`

- **Se salta**: errores de formato/parseo del CSV (`FlatFileParseException`, `BindException`, `NumberFormatException`).
- **No se salta**: cualquier otro error (fallo de BD, error de lógica) → el Job falla (fail-fast), porque no es seguro ignorarlo.
- Límite de **100 skips** (elevado desde 10 porque los CSV legacy oficiales contienen decenas de fechas imposibles como `2024-13-01`; con el límite en 10 el Job de transacciones abortaba). La política es *stateless*: usa el `skipCount` que recibe de Spring Batch, que es **propio de cada StepExecution**. En el modelo particionado esto significa que **el límite se aplica por partición**: una partición que sature sus skips no consume el cupo de las otras.

### Retry Policy — `customRetryPolicy` (con backoff exponencial)

- Solo reintenta `TransientDataAccessException` (errores **transitorios** de BD: timeouts, deadlocks, caídas momentáneas). Nunca reintenta datos inválidos.
- Hasta **3 reintentos** con **backoff exponencial**: 500ms → 1s → 2s (`multiplier = 2.0`), para no saturar la BD si está con problemas.

### Resiliencia aislada por Worker

El `minionStep` integra las **mismas** políticas (`.faultTolerant().skipPolicy(...).retryPolicy(...)`). Como cada partición es una `StepExecution` independiente con su propia transacción por chunk, un fallo o saturación de skips en una partición **solo afecta a esa partición**; los workers restantes conservan su trabajo confirmado.

---

## Comparativa de rendimiento

> **Cómo obtener las métricas**: cada Step registra sus métricas vía `PerformanceStepListener`, que loguea tiempo (ms), hilo, leídos, escritos, saltados y reintentos. En modo particionado verás una línea por cada worker (`minionStep:partition-N`). Los "errores omitidos" se cuentan con `SELECT COUNT(*) FROM data_errors;` tras la ejecución.

### Configuraciones a comparar

| Config | Modelo | gridSize | Hilos | Chunk | Cómo ejecutar |
|---|---|---|---|---|---|
| **A** | Secuencial (monohilo) | — | 1 | 5 | Multihilo con pool = 1 hilo |
| **B** | Multihilo básico (S2) | — | 3 | 5 | `mvn spring-boot:run` (por defecto) |
| **C** | Particionado (S3) | 3 | 3 | 5 | `--batch.partition.enabled=true --batch.partition.grid-size=3` |
| **D** | Particionado optimizado | 5 | 5 | 5 | `--batch.partition.enabled=true --batch.partition.grid-size=5` |

### Matriz de resultados (datos reales)

Ejecuciones reales sobre **MariaDB 10.11** (WSL, puerto 3307), dataset `intereses.csv` con **1000 registros** (Opción B: clave subrogada `id`, sin colapso de duplicados). Métrica de tiempo: paso de cálculo de intereses según `PerformanceStepListener` (`interestStep` en A/B; `partitionInterestManagerStep` que orquesta los workers en C/D). Anomalías: `SELECT COUNT(*) FROM data_errors WHERE proceso='monthlyInterestJob'`.

| Config | Descripción | Tiempo intereses (ms) | Registros procesados | Anomalías (`data_errors`) |
|---|---|---|---|---|
| **A** | Secuencial, 1 hilo, chunk 5 | 16 472 | 1000 | 718 |
| **B** | Multihilo, 3 hilos, chunk 5 | 17 264 | 1000 | 718 |
| **C** | Particionado, gridSize 3, hilos 3 | **2 979** | 1000 | 718 |
| **D** | Particionado, gridSize 5, hilos 5 | 6 093 | 1000 | 718 |

Detalle por worker en el modelo particionado:

- **Config C (gridSize=3)**: rango `id [1,1000]` → `partition-0 [1,334]`, `partition-1 [335,668]`, `partition-2 [669,1000]`. Los 3 workers corrieron en paralelo (~2 800–2 955 ms cada uno) en hilos `partition-worker-1/2/3`.
- **Config D (gridSize=5)**: 5 particiones de 200 registros. Cada worker tardó ~5 600–6 045 ms — **más** que en C pese a menos carga por partición.

> El número de anomalías (**718**) es **idéntico** en las 4 configuraciones: procesan los mismos 1000 registros con las mismas reglas. Esto demuestra que el escalado **no altera la corrección** — solo cambia el tiempo.

### Evidencia de ejecución (log real)

> Las capturas de pantalla de la terminal se encuentran en la carpeta [`evidencias/`](evidencias/).

**1. Paralelismo real (Config C, gridSize=3)** — 3 workers concurrentes en hilos distintos:

![Config C — Particionado gridSize=3](evidencias/config-c-particionado-g3.png)

```
[PARTITION] Rango detectado en tabla interests: id [1, 1000]
[PARTITION] partition-0 -> rango [1, 334]
[PARTITION] partition-1 -> rango [335, 668]
[PARTITION] partition-2 -> rango [669, 1000]
[PARTITION] gridSize solicitado=3 | particiones creadas=3 | rango total=[1, 1000]
[PERFORMANCE] Step 'minionStep:partition-2' [hilo=partition-worker-2] finalizado en 2791 ms | leidos=332 | escritos=332
[PERFORMANCE] Step 'minionStep:partition-0' [hilo=partition-worker-1] finalizado en 2938 ms | leidos=334 | escritos=334
[PERFORMANCE] Step 'minionStep:partition-1' [hilo=partition-worker-3] finalizado en 2955 ms | leidos=334 | escritos=334
Step: [partitionInterestManagerStep] executed in 2s979ms
```

**2. Resiliencia — skip de errores estructurales (`LoggingSkipListener`)** — fechas imposibles `2024-13-01` saltadas sin detener el Job:

```
[SKIP-LECTURA] Registro saltado al leer el CSV. Motivo: Parsing error at line: 8 ... input=[7,2024-13-01,700,debito]
[SKIP-LECTURA] Registro saltado al leer el CSV. Motivo: Parsing error at line: 24 ... input=[23,2024-13-01,1000,credito]
...
[PERFORMANCE] Step 'transactionStep' [hilo=main] finalizado en 9648 ms | leidos=945 | escritos=785 | saltados=55 | reintentos=0 | exitStatus=COMPLETED
```

**3. Los 3 Jobs completados (Config A/B, modelo multihilo)**:

![Config A — Monohilo secuencial](evidencias/config-a-monohilo.png)

![Config B — Multihilo 3 hilos](evidencias/config-b-multihilo.png)

```
Job: [SimpleJob: [name=dailyTransactionJob]] ... status: [COMPLETED]
Job: [SimpleJob: [name=monthlyInterestJob]] ... status: [COMPLETED]
Job: [SimpleJob: [name=annualStatementJob]] ... status: [COMPLETED]
```

**4. Config D — Particionado gridSize=5**:

![Config D — Particionado gridSize=5](evidencias/config-d-particionado-g5.png)

**5. Anomalías de negocio auditadas (consulta real a la BD)**:

![Consulta data_errors en MariaDB](evidencias/data-errors-query.png)

```
+--------------------+-------+
| proceso            | total |
+--------------------+-------+
| monthlyInterestJob |   718 |
+--------------------+-------+
```

### Conclusiones de la comparativa

Los datos reales arrojan una conclusión clara y matizada:

- **A vs B (secuencial vs multihilo)**: prácticamente **iguales** (16 472 ms vs 17 264 ms; B incluso levemente peor). El multihilo por chunks **no aceleró** el cálculo de intereses porque el cuello de botella no es CPU sino las **escrituras a la BD una por una**, que se serializan de todos modos. El overhead de coordinación de hilos sobre un único reader compartido explica el ligero empeoramiento.

- **B vs C (multihilo vs particionado, mismos 3 hilos)**: salto **drástico** de 17 264 ms a **2 979 ms (~5,8× más rápido)**. La diferencia decisiva es que en el particionado cada worker tiene **su propio reader acotado a un rango disjunto de `id`** y **su propia conexión**, permitiendo que lectura, procesamiento y escritura de los 3 rangos ocurran realmente en paralelo. Esto confirma que el particionamiento Manager/Worker escala donde el multihilo por chunks no lo hace.

- **C vs D (gridSize 3 vs 5)**: subir a 5 particiones **empeoró** el tiempo (2 979 ms → 6 093 ms). Con más workers que núcleos físicos disponibles y más escritores concurrentes compitiendo por el pool y por MariaDB, aparece **contención**: los hilos se disputan CPU y conexiones en vez de sumar throughput. Más paralelismo nominal no equivale a más rendimiento.

**Configuración óptima: C (gridSize=3, hilos=3, chunk 5)**. Justificación técnica del balance:

- **Hilos (`TaskExecutor`)**: 3 workers ≈ núcleos útiles de la máquina de prueba → paralelismo real sin sobre-suscripción de CPU.
- **Particiones (`gridSize`)**: 3 rangos disjuntos de ~334 filas reparten la carga de forma uniforme y sin solapamiento, maximizando el trabajo independiente por worker.
- **Pool HikariCP (`gridSize + 2`)**: con gridSize=3 el pool efectivo (8 en esta corrida, ≥ 3+2) garantiza una conexión por worker más margen para el JobRepository, el manager y las transacciones de auditoría `REQUIRES_NEW`, evitando que los workers esperen conexión. Al pasar a gridSize=5 el sistema no gana porque el límite pasa a ser la CPU y la capacidad de escritura de MariaDB, no el número de conexiones.

En síntesis: el punto óptimo se alcanza cuando `gridSize ≈ núcleos disponibles` y el pool de conexiones cubre `gridSize + 2`; escalar más allá introduce contención que degrada el rendimiento.

---

## Cómo ejecutar el proyecto

### 1. Requisitos previos

- Java 17 instalado
- MySQL o MariaDB corriendo localmente
- Crear la base de datos:

```sql
CREATE DATABASE bank_batch;
```

### 2. Configurar la conexión (credenciales por variables de entorno)

Las credenciales se leen desde variables de entorno con defaults seguros para desarrollo local. La URL incluye `createDatabaseIfNotExist=true` (crea `bank_batch` si no existe) y `allowPublicKeyRetrieval=true&useSSL=false` (necesarios para autenticar contra servidores MySQL 8 / MariaDB en local sin SSL):

```properties
spring.datasource.url=${DB_URL:jdbc:mariadb://localhost:3306/bank_batch?createDatabaseIfNotExist=true&allowPublicKeyRetrieval=true&useSSL=false}
spring.datasource.username=${DB_USERNAME:root}
spring.datasource.password=${DB_PASSWORD:root}
```

> Las pruebas de rendimiento de este informe se ejecutaron contra MariaDB 10.11 en WSL en el puerto **3307**. Si tu servidor usa otro puerto, ajusta `DB_URL`.

En Windows (PowerShell), para sobrescribir la contraseña antes de ejecutar:

```powershell
$env:DB_PASSWORD='tu_password'
```

### 3. Compilar y ejecutar

```bash
mvn clean compile
```

**Modelo multihilo (Semana 2)** — ejecuta los 3 Jobs en orden vía `JobRunner`:

```bash
mvn spring-boot:run
```

**Configuración A — Monohilo (1 hilo)**:

```powershell
.\mvnw.cmd spring-boot:run "-Dspring-boot.run.arguments=--batch.multihilo.threads=1"
```

**Modelo particionado (Semana 3)** — ejecución aislada para comparar:

```powershell
# Config C — gridSize 3
.\mvnw.cmd spring-boot:run "-Dspring-boot.run.arguments=--batch.partition.enabled=true --batch.partition.grid-size=3"

# Config D — gridSize 5
.\mvnw.cmd spring-boot:run "-Dspring-boot.run.arguments=--batch.partition.enabled=true --batch.partition.grid-size=5"
```

> En PowerShell, todo el argumento `-D...` debe ir **entre comillas** (como se muestra), o el shell lo interpreta mal.

### 4. Verificar resultados

```sql
SELECT * FROM daily_transaction_summary;
SELECT * FROM interests;
SELECT * FROM annual_statements;
SELECT * FROM annual_statement_summary;
SELECT * FROM data_errors;
SELECT COUNT(*) AS errores_omitidos FROM data_errors;
```

---

## Notas técnicas

- El proyecto usa Spring Batch 6.0.4, cuyos paquetes fueron reorganizados respecto a versiones anteriores (`org.springframework.batch.core.job`, `org.springframework.batch.core.step`, `org.springframework.batch.infrastructure.item`, `org.springframework.batch.infrastructure.repeat`, entre otros).
- La ejecución de los Jobs usa `JobOperator`, que en Spring Batch 6 reemplaza al ahora *deprecated* `JobLauncher`. `JobOperator` extiende `JobLauncher` y añade `stop`/`restart`/`abandon`; su método `start(Job, JobParameters)` sustituye directamente al antiguo `run(Job, JobParameters)`.
- La conversión de fechas de texto (`String`) a `LocalDate` en los `FlatFileItemReader` requiere un `PropertyEditor` personalizado, ya que `BeanWrapperFieldSetMapper` no la resuelve por defecto.
- El particionamiento se aplica al cálculo de intereses porque el reparto por rango de clave requiere una fuente consultable por rango (base de datos con `JdbcPagingItemReader`), a diferencia del `FlatFileItemReader` que lee el CSV secuencialmente.
- Las credenciales de BD se externalizan por variables de entorno (`DB_URL`, `DB_USERNAME`, `DB_PASSWORD`) con defaults locales, evitando contraseñas en texto plano en el repositorio.

### Nota: Opción B — clave subrogada

La tabla `interests` usa una clave subrogada `id BIGINT AUTO_INCREMENT PRIMARY KEY`, y `cuenta_id` queda como columna normal (`NOT NULL`, sin ser PK). Motivo: los CSV oficiales traen `cuenta_id` **duplicado** (una misma cuenta aparece en muchas filas). Si `cuenta_id` fuera PK, el INSERT colapsaría todas esas filas en una sola y se perderían registros. Con `id` subrogado se persisten **los 1000 registros** y el particionamiento reparte el rango completo de filas sin colapso. Por eso los readers/writers particionados y el `RangePartitioner` operan sobre `id`, no sobre `cuenta_id`.

### Correcciones de estabilidad aplicadas (saneamiento y benchmarking)

- **Parseo flexible de fechas** (`FlexibleLocalDateEditor`): los CSV mezclan formatos (`yyyy-MM-dd`, `dd-MM-yyyy`, `dd/MM/yyyy`, `yyyy/MM/dd`) e incluyen fechas imposibles (`2024-13-01`). El editor prueba los formatos y, ante fecha inválida, lanza `NumberFormatException` — que **sí** está cubierta por `CustomSkipPolicy`, de modo que el registro se salta en vez de tumbar el Job.
- **Filtrado de items irrecuperables**: `TransactionProcessor` audita la anomalía en `data_errors` y retorna `null` cuando el monto o la fecha son nulos, evitando que lleguen al writer (NPE) sin detener el Job.
- **Cierre limpio para benchmarking**: los executors usan hilos daemon y `JobRunner`/`PartitionJobRunner` invocan `System.exit(SpringApplication.exit(context))` al terminar, para que cada corrida de medición finalice la JVM de forma determinista.
- **Compatibilidad de versión**: el proyecto se fija en **Java 17** (versión del entorno de ejecución; Spring Boot 4.1 exige 17 como mínimo).
