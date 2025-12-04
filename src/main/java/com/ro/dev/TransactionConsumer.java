package com.ro.dev;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ro.avro.Transaction;
import io.quarkus.runtime.Startup;
import io.quarkus.runtime.StartupEvent;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import org.apache.avro.Conversions;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

@ApplicationScoped
public class TransactionConsumer {

    private final String topic = "cc-loc-transactions";
    private final AtomicBoolean running = new AtomicBoolean(true);


    /*@PostConstruct
    public void start() {
        System.out.println("🚀 TransactionConsumer initializing...");
        new Thread(this::runConsumer).start();
    }*/
    // Se ejecuta en el arranque de Quarkus
    public void onStart(@Observes StartupEvent ev) {
        System.out.println("🚀 TransactionConsumer initializing...");
        new Thread(this::runConsumer, "tx-consumer-thread").start();
    }

    public void runConsumer() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "172.22.71.147:9092"); //172.22.71.147:9094,172.22.71.147:9096
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "transaction-consumer-group-01"); // <– grupo nuevo
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "io.confluent.kafka.serializers.KafkaAvroDeserializer");
        props.put("schema.registry.url", "http://172.22.71.147:8081");
        props.put("specific.avro.reader", "true");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false"); // control manual de commits
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "500"); // ajustar según procesamiento
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "10000");
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, "300000"); // si el procesamiento es pesado aumentar

        props.put("auto.register.schemas", "true");
        props.put("use.latest.version", "true");


        final Map<TopicPartition, OffsetAndMetadata> currentOffsets = Collections.synchronizedMap(new HashMap<>());
        final KafkaConsumer<String, Transaction>[] consumerHolder = new KafkaConsumer[1];

        final Map<Integer, Long> partitionCounts = new ConcurrentHashMap<>();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            running.set(false);
            if (consumerHolder[0] != null) {
                consumerHolder[0].wakeup();
            }
        }));

        KafkaConsumer<String, Transaction> consumer = new KafkaConsumer<>(props);
        consumerHolder[0] = consumer;

        ConsumerRebalanceListener rebalanceListener = new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                try {
                    if (!currentOffsets.isEmpty()) {
                        consumer.commitSync(currentOffsets);
                    }
                } catch (Exception e) {
                    System.err.println("❌ Commit on revoke failed: " + e.getMessage());
                }

                // imprimir conteos parciales de las particiones revocadas
                for (TopicPartition tp : partitions) {
                    System.out.printf("🔁 Partition revoked: %s:%d -> processed=%d%n",
                            tp.topic(), tp.partition(), partitionCounts.getOrDefault(tp.partition(), 0L));
                }
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                // asegurar que existan entradas para las particiones asignadas
                for (TopicPartition tp : partitions) {
                    partitionCounts.putIfAbsent(tp.partition(), 0L);
                }
            }
        };

        try {
            consumer.subscribe(Collections.singletonList(topic), rebalanceListener);

            // forzar una poll inicial para ver asignaciones
            consumer.poll(Duration.ofMillis(500));
            System.out.println("✅ Subscribed to topic. Assigned partitions:");
            consumer.assignment().forEach(tp -> {
                System.out.println(tp.topic() + ":" + tp.partition());
                partitionCounts.putIfAbsent(tp.partition(), 0L);
            });

            while (running.get()) {
                ConsumerRecords<String, Transaction> records = consumer.poll(Duration.ofMillis(1000));
                if (records.isEmpty()) {
                    continue;
                }



                for (ConsumerRecord<String, Transaction> record : records) {
                    Transaction tx = record.value();
                    try {
                        BigDecimal amount = new Conversions.DecimalConversion().fromBytes(
                                tx.getAmount(),
                                LogicalTypes.decimal(20, 2).addToSchema(Schema.create(Schema.Type.BYTES)),
                                LogicalTypes.decimal(20, 2)
                        );

                        // incrementar contador por partición (thread-safe)
                        partitionCounts.merge(record.partition(), 1L, Long::sum);

                        // guardar offset+1 para commit
                        TopicPartition tp = new TopicPartition(record.topic(), record.partition());
                        currentOffsets.put(tp, new OffsetAndMetadata(record.offset() + 1));


                       /* System.out.printf("📥 Transaction received: topic=%s partition=%d offset=%d id=%s account=%s amount=%s type=%s time=%s%n",
                                record.topic(),
                                record.partition(),
                                record.offset(),
                                tx.getTransactionId(),
                                tx.getAccountId(),
                                amount,
                                tx.getType(),
                                tx.getTimestamp()
                        );*/
                    } catch (Exception e) {
                        System.err.println("❌ Error deserializing/processing: " + e.getMessage());
                        e.printStackTrace();
                        // decidir política: skip, retry, o detener
                    }
                }

                // mostrar totals por partición en este batch
                System.out.print("📊 Batch processed:");
                consumer.assignment().stream()
                        .sorted(Comparator.comparingInt(TopicPartition::partition))
                        .forEach(tp -> System.out.printf(" partition %d=%d", tp.partition(), partitionCounts.getOrDefault(tp.partition(), 0L)));
                System.out.println();

                // confirmar sincronamente el batch procesado
                try {
                    consumer.commitSync(new HashMap<>(currentOffsets));
                } catch (Exception e) {
                    System.err.println("❌ Commit failed: " + e.getMessage());
                }
            }


        } catch (WakeupException we) {
            // esperado durante shutdown
        } finally {

            try {
                if (!currentOffsets.isEmpty()) {
                    consumer.commitSync(currentOffsets);
                }
            } catch (Exception ignored) {}
            // imprimir conteos finales por partición
            System.out.println("📊 Final counts per partition:");
            consumer.assignment().stream()
                    .sorted(Comparator.comparingInt(TopicPartition::partition))
                    .forEach(tp -> System.out.printf("partition %d=%d%n", tp.partition(), partitionCounts.getOrDefault(tp.partition(), 0L)));
            consumer.close();
            System.out.println("Consumer closed.");
        }
    }
}
