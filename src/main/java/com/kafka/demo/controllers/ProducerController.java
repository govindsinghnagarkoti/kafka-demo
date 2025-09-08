package com.kafka.demo.controllers;
import com.kafka.demo.consumers.SimpleConsumer;
import com.kafka.demo.producers.SimpleProducer;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;


@RestController
public class ProducerController {
    @GetMapping("/send")
    public String send(@RequestParam String message) {
        SimpleProducer.sendMessage(message);
        return "Hello from Spring Boot + Kafka!";
    }

    @GetMapping("/receive")
    public String receive() {
        SimpleConsumer.receiveMessages();
        return "Hello from Spring Boot + Kafka!";
    }
}
