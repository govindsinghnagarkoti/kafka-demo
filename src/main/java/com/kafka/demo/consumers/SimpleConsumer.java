package com.kafka.demo.consumers;


import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

public class SimpleConsumer {
    static String topic = "test-topic";

    private static KafkaConsumer<String, String> constructConsumer(){
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "java-consumer-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"); // start from beginning
        return new KafkaConsumer<>(props);
    }
    static KafkaConsumer<String, String> consumer=constructConsumer();

    public static void receiveMessages() {
            consumer.subscribe(Collections.singletonList(topic));
            System.out.println("Consumer started, waiting for messages...");
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                for (ConsumerRecord<String, String> rec : records) {
                    System.out.printf("Consumed -> topic:%s partition:%d offset:%d key:%s value:%s%n",
                            rec.topic(), rec.partition(), rec.offset(), rec.key(), rec.value());
                }
            }

    }

    public static void batchProcessing() {
        consumer.subscribe(Collections.singletonList(topic));

        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(10000));
                List<ConsumerRecord<String, String>> batch = new ArrayList<>();

                for (ConsumerRecord<String, String> rec : records) {
                    System.out.printf("Consumed -> topic:%s partition:%d offset:%d key:%s value:%s%n",
                            rec.topic(), rec.partition(), rec.offset(), rec.key(), rec.value());
                    batch.add(rec);
                }

                if (!batch.isEmpty()) {
                    // process batch (e.g., save to DB in bulk)
                    processBatch(batch);

                    // commit only after successful processing
                    consumer.commitSync();
                    System.out.printf("Committed offsets after batch of %d records%n", batch.size());
                }
            }
        } finally {
            consumer.close();
        }
    }

    private static void processBatch(List<ConsumerRecord<String, String>> batch) {
        System.out.println("batch size "+batch.size());
    }

}

