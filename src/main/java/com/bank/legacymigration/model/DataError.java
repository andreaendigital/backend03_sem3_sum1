package com.bank.legacymigration.model;

public class DataError {

    private String proceso;
    private String registro;
    private String motivo;

    public DataError() {
    }

    public DataError(String proceso, String registro, String motivo) {
        this.proceso = proceso;
        this.registro = registro;
        this.motivo = motivo;
    }

    public String getProceso() {
        return proceso;
    }

    public void setProceso(String proceso) {
        this.proceso = proceso;
    }

    public String getRegistro() {
        return registro;
    }

    public void setRegistro(String registro) {
        this.registro = registro;
    }

    public String getMotivo() {
        return motivo;
    }

    public void setMotivo(String motivo) {
        this.motivo = motivo;
    }
}