-- =====================================================
-- LIMPIEZA DE TABLAS DE NEGOCIO (repetibilidad de pruebas)
-- =====================================================
-- Se recrean las tablas de negocio en cada arranque para garantizar el esquema
-- vigente (Opcion B con id subrogado) y datos limpios entre corridas de prueba.
-- NO se tocan las tablas internas de Spring Batch (BATCH_*).
DROP TABLE IF EXISTS daily_transaction_summary;
DROP TABLE IF EXISTS annual_statement_summary;
DROP TABLE IF EXISTS annual_statements;
DROP TABLE IF EXISTS interests;
DROP TABLE IF EXISTS data_errors;
DROP TABLE IF EXISTS transactions;

-- =====================================================
-- TABLA: TRANSACCIONES
-- =====================================================

CREATE TABLE IF NOT EXISTS transactions (
    id BIGINT PRIMARY KEY,
    fecha DATE NOT NULL,
    monto DECIMAL(15,2) NOT NULL,
    tipo VARCHAR(20) NOT NULL
);

-- =====================================================
-- TABLA: INTERESES
-- =====================================================

-- OPCION B: clave subrogada 'id' AUTO_INCREMENT como PRIMARY KEY.
-- Los CSV oficiales traen cuenta_id DUPLICADO (una cuenta aparece en muchas
-- filas). Si cuenta_id fuera PK, el INSERT colapsaria todas esas filas en una
-- sola y se perderian registros. Con 'id' subrogado se persisten TODOS los
-- registros del CSV y el particionamiento puede repartir el rango completo de
-- filas sin colapso.
--
-- saldo, edad y tipo se dejan NULLABLE porque los CSV traen estos campos vacios
-- en muchos registros. El InterestProcessor los trata como anomalia (interes en
-- 0) y los audita en data_errors, en vez de rechazar el INSERT a nivel de BD.
CREATE TABLE IF NOT EXISTS interests (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    cuenta_id BIGINT NOT NULL,
    nombre VARCHAR(100),
    saldo DECIMAL(15,2),
    edad INT,
    tipo VARCHAR(20),
    interes_calculado DECIMAL(15,2) DEFAULT 0.00,
    saldo_final DECIMAL(15,2) DEFAULT 0.00
);

-- =====================================================
-- TABLA: ESTADOS DE CUENTA ANUALES
-- =====================================================

CREATE TABLE IF NOT EXISTS annual_statements (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    cuenta_id BIGINT NOT NULL,
    fecha DATE NOT NULL,
    transaccion VARCHAR(30) NOT NULL,
    monto DECIMAL(15,2) NOT NULL,
    descripcion VARCHAR(255)
);

-- =====================================================
-- TABLA: REGISTRO DE ANOMALÍAS
-- =====================================================

CREATE TABLE IF NOT EXISTS data_errors (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    proceso VARCHAR(50) NOT NULL,
    registro VARCHAR(500) NOT NULL,
    motivo VARCHAR(255) NOT NULL,
    fecha_error TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- =====================================================
-- TABLA: RESUMEN DE TRANSACCIONES DIARIAS
-- =====================================================

CREATE TABLE IF NOT EXISTS daily_transaction_summary (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    fecha DATE NOT NULL UNIQUE,
    total_transacciones INT NOT NULL,
    total_creditos DECIMAL(15,2) NOT NULL,
    total_debitos DECIMAL(15,2) NOT NULL,
    anomalias INT NOT NULL
);

-- =====================================================
-- TABLA: RESUMEN ANUAL POR CUENTA (para auditorías)
-- =====================================================

CREATE TABLE IF NOT EXISTS annual_statement_summary (
    cuenta_id BIGINT PRIMARY KEY,
    total_movimientos INT NOT NULL,
    total_ingresos DECIMAL(15,2) NOT NULL,
    total_retiros DECIMAL(15,2) NOT NULL,
    saldo_neto_anual DECIMAL(15,2) NOT NULL
);