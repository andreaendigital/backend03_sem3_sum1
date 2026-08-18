# Legacy Migration — Banco XYZ

Migración de procesos batch legacy del Banco XYZ a **Spring Batch**, como parte de la modernización de sistemas. El proyecto reescribe tres procesos históricamente ejecutados en el sistema legacy: reporte de transacciones diarias, cálculo de intereses mensuales y generación de estados de cuenta anuales.

Datos de origen basados en: [github.com/KariVillagran/bank_legacy_data](https://github.com/KariVillagran/bank_legacy_data)

Repositorio del proyecto: [github.com/Catalina-cp/bank_legacymigration](https://github.com/Catalina-cp/bank_legacymigration)

---

## Tecnologías

- **Java 21**
- **Spring Boot 4.1.0**
- **Spring Batch 6.0.4**
- **MySQL / MariaDB** (base de datos relacional)
- **Maven** (gestión de dependencias)

---

## Estructura del proyecto

```
src/main/java/com/bank/legacymigration/
├── config/
│   ├── BatchConfig.java                  # Definición de los 3 Jobs, Steps, Readers y Writers
│   ├── JobRunner.java                    # Ejecuta los 3 Jobs en secuencia al iniciar la app
│   ├── DataErrorWriter.java              # Guarda anomalías individuales en la tabla data_errors
│   ├── AnnualStatementSummaryTasklet.java # Agrega el resumen anual por cuenta (SQL GROUP BY)
│   ├── CustomSkipPolicy.java             # Política personalizada de skip (tolerancia a fallos)
│   ├── RetryConfig.java                  # Política personalizada de retry (tolerancia a fallos)
│   └── TaskExecutorConfig.java           # Pool de 3 hilos para procesamiento en paralelo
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
2. **Resumen** (`annualStatementSummaryStep`): agrega los movimientos por cuenta (total de movimientos, total ingresos, total retiros, saldo neto anual) en `annual_statement_summary`, mediante una consulta SQL `GROUP BY`.

Registros con `cuenta_id`, fecha o monto nulos se descartan y quedan registrados en `data_errors`.

---

## Manejo de errores

Cada uno de los tres processors (`TransactionProcessor`, `InterestProcessor`, `AnnualStatementProcessor`) valida los datos de entrada. Cuando un registro es inválido o incompleto, además de aplicar la regla de negocio correspondiente (marcar anomalía, poner interés en 0, o descartar el registro), se guarda un detalle individual en la tabla `data_errors` con el proceso de origen, el registro completo y el motivo específico del error. Esto permite auditar exactamente qué datos fallaron y por qué, sin detener la ejecución del Job.

---

## Tolerancia a fallos (políticas personalizadas)

Además de la validación a nivel de negocio, los 3 Steps (`transactionStep`, `interestStep`, `annualStatementDetailStep`) usan `.faultTolerant()` de Spring Batch con dos políticas personalizadas propias (no las que trae Spring Batch por defecto):

### Skip Policy — `CustomSkipPolicy`

Decide qué errores se pueden "saltar" sin detener el Job:

- **Se salta**: errores de formato o parseo del CSV (`FlatFileParseException`, `BindException`, `NumberFormatException`) — por ejemplo, una línea corrupta o un dato mal escrito en el archivo de origen.
- **No se salta**: cualquier otro tipo de error (ej. fallo de conexión a base de datos, error inesperado de lógica) — en ese caso el Job se detiene, porque no es seguro ignorar ese tipo de fallo.
- Límite de 10 errores tolerados por Job; si se supera, el Job también se detiene.

### Retry Policy — `customRetryPolicy` (en `RetryConfig.java`)

Decide qué errores vale la pena reintentar automáticamente:

- Solo reintenta `TransientDataAccessException` (errores **transitorios** de base de datos: timeouts, deadlocks, caídas momentáneas de conexión) — nunca reintenta errores de datos inválidos, porque reintentar un dato corrupto no lo arregla.
- Hasta 3 reintentos, con espera creciente entre cada uno (backoff exponencial: 500ms → 1s → 2s), para no saturar la base de datos si está teniendo problemas.

---

## Políticas de escalamiento (paralelismo)

Los mismos 3 Steps usan un `AsyncTaskExecutor` (`TaskExecutorConfig.java`) configurado con un pool fijo de **3 hilos** (`corePoolSize = maxPoolSize = 3`), combinado con chunks de tamaño 5. Esto permite que Spring Batch procese varios chunks de 5 registros en paralelo (hasta 3 simultáneamente) en vez de uno por uno de forma secuencial en un solo hilo.

En los logs de ejecución, esto se puede evidenciar por los nombres de hilo (`batch-thread-1`, `batch-thread-2`, `batch-thread-3`) que aparecen durante el procesamiento de chunks, en lugar de solo `main`.

---

## Modelo de datos

| Tabla | Descripción |
|---|---|
| `daily_transaction_summary` | Resumen diario de transacciones (Job 1) |
| `interests` | Intereses calculados por cuenta (Job 2) |
| `annual_statements` | Detalle de movimientos anuales por cuenta (Job 3) |
| `annual_statement_summary` | Resumen anual agregado por cuenta (Job 3) |
| `data_errors` | Registro de anomalías detectadas en los 3 procesos |
| `transactions` | Tabla reservada para almacenamiento de transacciones crudas (no utilizada actualmente) |

El script completo de creación de tablas está en `src/main/resources/schema.sql` y se ejecuta automáticamente al iniciar la aplicación (`spring.batch.jdbc.initialize-schema=always` y `spring.sql.init.mode=always`).

---

## Cómo ejecutar el proyecto

### 1. Requisitos previos

- Java 21 instalado
- MySQL o MariaDB corriendo localmente
- Crear la base de datos:

```sql
CREATE DATABASE bank_batch;
```

### 2. Configurar la conexión

Edita `src/main/resources/application.properties` con tus credenciales de base de datos:

```properties
spring.datasource.url=jdbc:mariadb://localhost:3306/bank_batch
spring.datasource.username=root
spring.datasource.password=TU_PASSWORD
```

### 3. Compilar y ejecutar

```bash
mvn clean compile
mvn spring-boot:run
```

Al iniciar, la aplicación ejecuta automáticamente los 3 Jobs en orden (`dailyTransactionJob` → `monthlyInterestJob` → `annualStatementJob`) mediante un `CommandLineRunner` (`JobRunner.java`). Cada ejecución usa un parámetro `timestamp` único, por lo que los Jobs pueden volver a correrse sin conflictos con el historial interno de Spring Batch.

### 4. Verificar resultados

```sql
SELECT * FROM daily_transaction_summary;
SELECT * FROM interests;
SELECT * FROM annual_statements;
SELECT * FROM annual_statement_summary;
SELECT * FROM data_errors;
```

---

## Notas técnicas

- El proyecto usa Spring Batch 6.0.4, cuyos paquetes fueron reorganizados respecto a versiones anteriores (`org.springframework.batch.core.job`, `org.springframework.batch.core.step`, `org.springframework.batch.infrastructure.item`, `org.springframework.batch.infrastructure.repeat`, entre otros).
- `JobLauncher` aparece marcado como *deprecated* en esta versión (a favor de `JobOperator`), pero sigue siendo funcional; se mantuvo por simplicidad.
- La conversión de fechas de texto (`String`) a `LocalDate` en los `FlatFileItemReader` requiere un `PropertyEditor` personalizado, ya que `BeanWrapperFieldSetMapper` no la resuelve por defecto.
