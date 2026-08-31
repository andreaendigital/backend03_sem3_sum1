package com.bank.legacymigration.model;

import java.math.BigDecimal;
import java.time.LocalDate;

public class AnnualStatement {

    private Long cuentaId;
    private LocalDate fechaTransaccion;
    private BigDecimal monto;
    private String descripcion;
    private String transaccionOrigen; // valor crudo del CSV (deposito/retiro/compra/pago); informativo
    private String transaccion;       // "ingreso" o "retiro", calculado según el signo del monto

    public AnnualStatement() {
    }

    public AnnualStatement(Long cuentaId, LocalDate fechaTransaccion,
                           BigDecimal monto, String descripcion) {
        this.cuentaId = cuentaId;
        this.fechaTransaccion = fechaTransaccion;
        this.monto = monto;
        this.descripcion = descripcion;
    }

    public Long getCuentaId() {
        return cuentaId;
    }

    public void setCuentaId(Long cuentaId) {
        this.cuentaId = cuentaId;
    }

    public LocalDate getFechaTransaccion() {
        return fechaTransaccion;
    }

    public void setFechaTransaccion(LocalDate fechaTransaccion) {
        this.fechaTransaccion = fechaTransaccion;
    }

    public BigDecimal getMonto() {
        return monto;
    }

    public void setMonto(BigDecimal monto) {
        this.monto = monto;
    }

    public String getDescripcion() {
        return descripcion;
    }

    public void setDescripcion(String descripcion) {
        this.descripcion = descripcion;
    }

    public String getTransaccionOrigen() {
        return transaccionOrigen;
    }

    public void setTransaccionOrigen(String transaccionOrigen) {
        this.transaccionOrigen = transaccionOrigen;
    }

    public String getTransaccion() {
        return transaccion;
    }

    public void setTransaccion(String transaccion) {
        this.transaccion = transaccion;
    }

    @Override
    public String toString() {
        return "AnnualStatement{" +
                "cuentaId=" + cuentaId +
                ", fechaTransaccion=" + fechaTransaccion +
                ", monto=" + monto +
                ", descripcion='" + descripcion + '\'' +
                ", transaccion='" + transaccion + '\'' +
                '}';
    }
}