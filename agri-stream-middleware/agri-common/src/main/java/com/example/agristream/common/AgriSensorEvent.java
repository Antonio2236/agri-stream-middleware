package com.example.agristream.common;

public class AgriSensorEvent {
    private String sensorId;
    private long timestamp;
    private double humidity;
    private double temperature;
    private String status; // e.g. OK, LOW_BATTERY

    public AgriSensorEvent() {
    }

    public AgriSensorEvent(String sensorId, long timestamp, double humidity, double temperature, String status) {
        this.sensorId = sensorId;
        this.timestamp = timestamp;
        this.humidity = humidity;
        this.temperature = temperature;
        this.status = status;
    }

    public String getSensorId() {
        return sensorId;
    }

    public void setSensorId(String sensorId) {
        this.sensorId = sensorId;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    public double getHumidity() {
        return humidity;
    }

    public void setHumidity(double humidity) {
        this.humidity = humidity;
    }

    public double getTemperature() {
        return temperature;
    }

    public void setTemperature(double temperature) {
        this.temperature = temperature;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    @Override
    public String toString() {
        return "AgriSensorEvent{" +
                "sensorId=" + sensorId +
                ", timestamp=" + timestamp +
                ", humidity=" + humidity +
                ", temperature=" + temperature +
                ", status=" + status +
                "}";
    }
}
