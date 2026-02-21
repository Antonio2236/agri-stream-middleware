package com.example.agristream.producer;

import com.example.agristream.common.AgriSensorEvent;
import com.example.agristream.common.Jsons;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Properties;
import java.util.Random;

public class AgriSensorProducerApp {

    private static final Logger log = LoggerFactory.getLogger(AgriSensorProducerApp.class);

    public static void main(String[] args) {
        String bootstrap = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String topic = env("KAFKA_TOPIC", "agri-sensor-data");
        String sensorId = env("SENSOR_ID", "SENSOR-A1");

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // Affidabilità / resilienza
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.toString(Integer.MAX_VALUE));
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5");
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "120000");
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "30000");
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "5000");

        // Throughput (batching)
        props.put(ProducerConfig.LINGER_MS_CONFIG, "20");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, Integer.toString(32 * 1024));

        log.info("Starting producer. bootstrap={}, topic={}, sensorId={}", bootstrap, topic, sensorId);

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            Random rnd = new Random();
            double humidity = 55.0;

            while (true) {
                // Simulazione: umidità tende a scendere, con piccoli “rimbalzi”
                humidity += (rnd.nextDouble() - 0.65) * 4.0;
                humidity = clamp(humidity, 5.0, 95.0);

                double temperature = 12.0 + rnd.nextDouble() * 20.0;
                String status = humidity < 15 ? "LOW_BATTERY" : "OK"; // solo a scopo demo

                AgriSensorEvent event = new AgriSensorEvent(
                        sensorId,
                        Instant.now().toEpochMilli(),
                        round2(humidity),
                        round2(temperature),
                        status
                );

                String payload = Jsons.toJson(event);
                ProducerRecord<String, String> record = new ProducerRecord<>(topic, sensorId, payload);

                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        log.error("Send failed (will be retried by Kafka client): {}", exception.getMessage(), exception);
                    } else {
                        log.info("Sent -> topic={}, partition={}, offset={}, payload={}",
                                metadata.topic(), metadata.partition(), metadata.offset(), payload);
                    }
                });

                // frequenza campionamento (demo)
                Thread.sleep(1000);
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted. Exiting.");
        } catch (Exception e) {
            log.error("Fatal error", e);
            System.exit(1);
        }
    }

    private static String env(String key, String def) {
        String v = System.getenv(key);
        return (v == null || v.isBlank()) ? def : v.trim();
    }

    private static double clamp(double v, double min, double max) {
        return Math.max(min, Math.min(max, v));
    }

    private static double round2(double v) {
        return Math.round(v * 100.0) / 100.0;
    }
}
