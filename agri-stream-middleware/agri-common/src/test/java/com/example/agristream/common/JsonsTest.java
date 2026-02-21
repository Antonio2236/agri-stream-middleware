package com.example.agristream.common;


import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class JsonsTest {

    @Test
    void roundTrip() {
        AgriSensorEvent e = new AgriSensorEvent("S1", 123L, 42.5, 18.1, "OK");
        String json = Jsons.toJson(e);
        AgriSensorEvent back = Jsons.fromJson(json, AgriSensorEvent.class);

        assertEquals("S1", back.getSensorId());
        assertEquals(123L, back.getTimestamp());
        assertEquals(42.5, back.getHumidity(), 0.0001);
        assertEquals(18.1, back.getTemperature(), 0.0001);
        assertEquals("OK", back.getStatus());
    }
}
