package com.example.agristream.consumer;

import com.example.agristream.common.AgriSensorEvent;
import com.example.agristream.common.Jsons;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

public class IrrigationConsumerApp {

    private static final Logger log = LoggerFactory.getLogger(IrrigationConsumerApp.class);

    public static void main(String[] args) {
        String bootstrap = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String topic = env("KAFKA_TOPIC", "agri-sensor-data");
        double threshold = Double.parseDouble(env("HUMIDITY_THRESHOLD", "30"));

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        String groupId = env("KAFKA_GROUP_ID", "agri-irrigation-service");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "1000");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "50");

        final KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        final AtomicBoolean running = new AtomicBoolean(true);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            running.set(false);
            consumer.wakeup();
        }));

        log.info("Starting consumer. bootstrap={}, topic={}, threshold={}", bootstrap, topic, threshold);

        try {
            consumer.subscribe(Collections.singletonList(topic));

            while (running.get()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));

                for (ConsumerRecord<String, String> r : records) {
                    try {
                        AgriSensorEvent event = Jsons.fromJson(r.value(), AgriSensorEvent.class);

                        log.info("Received <- key={}, partition={}, offset={}, event={}",
                                r.key(), r.partition(), r.offset(), event);

                        if (event.getHumidity() < threshold) {
                            log.warn("ATTIVAZIONE POMPE (simulazione) -> sensorId={}, humidity={} < threshold={}",
                                    event.getSensorId(), event.getHumidity(), threshold);
                        }
                    } catch (Exception parseError) {
                        // Poison message: non facciamo crashare il servizio
                        log.error("Invalid message (skipped). key={}, partition={}, offset={}, error={}",
                                r.key(), r.partition(), r.offset(), parseError.getMessage());
                    }
                }
            }
        } catch (WakeupException we) {
            // expected on shutdown
        } finally {
            try {
                consumer.close(Duration.ofSeconds(5));
            } catch (Exception e) {
                log.warn("Error on close: {}", e.getMessage());
            }
            log.info("Consumer stopped.");
        }
    }

    private static String env(String key, String def) {
        String v = System.getenv(key);
        return (v == null || v.isBlank()) ? def : v.trim();
    }
}
