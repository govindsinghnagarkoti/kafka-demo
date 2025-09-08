package com.kafka.demo.producers;


import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

public class SimpleProducer {
    public static void sendMessage(String message) {
        String topic = "test-topic";
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all"); // durability

        try (KafkaProducer<String, String> producer = new KafkaProducer<String, String>(props)) {

                String key = "hard-coded";
                String value = message;
                ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.err.printf("Send failed for record %s: %s%n", value, exception.getMessage());
                    } else {
                        System.out.printf("Produced -> topic:%s partition:%d offset:%d key:%s value:%s%n",
                                metadata.topic(), metadata.partition(), metadata.offset(), key, value);
                    }
                });

            producer.flush();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
