package com.gohul.spring_reactive_kafka.Section5.kafka_with_spring;

import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.kafka.core.reactive.ReactiveKafkaConsumerTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class ConsumerRunner implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(ConsumerRunner.class);
    private final ReactiveKafkaConsumerTemplate<String, CustomProduct> template;


    @Override
    public void run(String... args) throws Exception {

        template.receive()
                .doOnNext(rec -> log.info("Record Key: {}, Value: {}", rec.key(), rec.value()))
                .subscribe();

    }
}
