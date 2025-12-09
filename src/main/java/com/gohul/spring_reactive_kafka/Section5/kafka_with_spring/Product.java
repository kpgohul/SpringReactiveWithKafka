package com.gohul.spring_reactive_kafka.Section5.kafka_with_spring;

import lombok.*;

@AllArgsConstructor
@NoArgsConstructor
@Getter @Setter
@ToString
public class Product {

    private Long id;
    private String name;
    private Double price;

}
