package com.gohul.spring_reactive_kafka.Section5.kafka_with_spring;

import com.github.javafaker.Faker;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.kafka.core.reactive.ReactiveKafkaConsumerTemplate;
import org.springframework.kafka.core.reactive.ReactiveKafkaProducerTemplate;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import reactor.kafka.receiver.ReceiverOptions;
import reactor.kafka.sender.SenderOptions;

import java.util.List;

@Configuration
public class KafkaConfig {

    @Bean
    public ReceiverOptions<String, CustomProduct> receiverOptions(KafkaProperties kafkaProperties){
        return ReceiverOptions.<String, CustomProduct>create(kafkaProperties.buildConsumerProperties())
                .consumerProperty(JsonDeserializer.REMOVE_TYPE_INFO_HEADERS, "false")
                .consumerProperty(JsonDeserializer.USE_TYPE_INFO_HEADERS, false)
                .consumerProperty(JsonDeserializer.VALUE_DEFAULT_TYPE, CustomProduct.class)
                .subscription(List.of("order-event"));
    }

    @Bean
    public ReactiveKafkaConsumerTemplate<String, CustomProduct> consumerTemplate(ReceiverOptions<String, CustomProduct> options){
        return new ReactiveKafkaConsumerTemplate<>(options);
    }

    @Bean
    public SenderOptions<String, Product> senderOptions(KafkaProperties properties){
        return SenderOptions.create(properties.buildProducerProperties());
    }

    @Bean
    public ReactiveKafkaProducerTemplate<String, Product> productReactiveKafkaProducerTemplate(SenderOptions<String, Product> senderOptions){
        return new ReactiveKafkaProducerTemplate<>(senderOptions);
    }

    @Bean
    public Faker faker(){
        return new Faker();
    }




}
