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

CREATE TABLE IF NOT EXISTS interests (
    cuenta_id BIGINT PRIMARY KEY,
    nombre VARCHAR(100) NOT NULL,
    saldo DECIMAL(15,2) NOT NULL,
    edad INT NOT NULL,
    tipo VARCHAR(20) NOT NULL,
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