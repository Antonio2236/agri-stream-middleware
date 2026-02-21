# AgriStream – Middleware asincrono (Kafka) per Agri-Tech

Questo repository contiene un **prototipo funzionante** di middleware orientato allo scambio di messaggi asincroni,
pensato per lo scenario “Smart Agriculture / Precision Farming”: sensori (producer) pubblicano misure (umidità/temperatura),
un sistema di irrigazione (consumer) le consuma ed esegue una logica decisionale.


## Architettura (high level)

- **Kafka** (broker) = buffer persistente / disaccoppiamento temporale
- **Producer** (`agri-sensor-producer`) = simula un sensore in campo e invia eventi JSON su un topic
- **Consumer** (`agri-irrigation-consumer`) = legge eventi e “attiva le pompe” se l’umidità scende sotto soglia

Topic di default: `agri-sensor-data`

## Requisiti

- Java 17+
- Maven 3.9+
- Docker + Docker Compose

## Avvio rapido

### 1) Avvia Kafka con Docker

```bash
docker compose up -d
docker compose ps
```

Kafka sarà esposto su `localhost:9092`.

### 2) Compila

```bash
mvn -q -DskipTests=false clean package
```

### 3) Avvia consumer (sistema irrigazione)

```bash
java -jar agri-irrigation-consumer/target/agri-irrigation-consumer.jar
```

### 4) Avvia producer (sensore)

```bash
java -jar agri-sensor-producer/target/agri-sensor-producer.jar
```

Vedrai i messaggi prodotti e, quando `humidity` scende sotto soglia, una logica tipo:

- `ATTIVAZIONE POMPE (simulazione)`

## Configurazione

Ogni modulo legge variabili d’ambiente (con default):

- `KAFKA_BOOTSTRAP_SERVERS` (default `localhost:9092`)
- `KAFKA_TOPIC` (default `agri-sensor-data`)
- `SENSOR_ID` (solo producer, default `SENSOR-A1`)
- `HUMIDITY_THRESHOLD` (solo consumer, default `30`)

Esempio:

```bash
HUMIDITY_THRESHOLD=35 KAFKA_TOPIC=agri-field-1-sensors   java -jar agri-irrigation-consumer/target/agri-irrigation-consumer.jar
```

## Affidabilità / resilienza

Producer:
- `acks=all`
- `enable.idempotence=true`
- `retries` elevato + `delivery.timeout.ms` e `request.timeout.ms` coerenti
- invio asincrono con callback (log successo/errore)

Consumer:
- consumer group (`group.id=agri-irrigation-service`)
- ciclo di polling robusto con gestione eccezioni di parsing (poison messages)

## Note “production-grade” (prossimi step)

Per un ambiente reale:
- abilitare **TLS** e autenticazione (**SASL/SCRAM** o mTLS)
- topic con partizioni/replica adeguate
- metriche (Prometheus/JMX), alerting, DLQ/retry topic
- gateway IoT per protocolli non TCP (LoRa/Zigbee) prima di Kafka

## Struttura repo

- `docker-compose.yml` – Kafka single-node (KRaft)
- `agri-common/` – modello evento + JSON utils
- `agri-sensor-producer/` – producer
- `agri-irrigation-consumer/` – consumer
