package com.gohul.spring_reactive_kafka.Section5.kafka_with_spring;

import com.github.javafaker.Faker;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.kafka.core.reactive.ReactiveKafkaProducerTemplate;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;

import java.time.Duration;

@Service
@RequiredArgsConstructor
public class ProducerRunner implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(ProducerRunner.class);
    private final ReactiveKafkaProducerTemplate<String, Product> producerTemplate;
    private final Faker faker;



    @Override
    public void run(String... args) throws Exception {
        productFlux()
                .flatMap(pro -> producerTemplate.send("order-event", pro.getId().toString(), pro))
                .doOnNext(sendRes -> log.info("Result: {}",sendRes.recordMetadata()))
                .subscribe();
    }

    private Flux<Product> productFlux(){
        return Flux.interval(Duration.ofSeconds(2))
                .take(100)
                .map(i -> new Product(
                        i,
                        faker.commerce().productName(),
                        faker.number().randomDouble(2, 1000, 10000))
                );
    }
}
