package com.gohul.spring_reactive_kafka.Section1.seeking_offset;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverOptions;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.regex.Pattern;

public class SimpleConsumer {

    private static final Logger log = LoggerFactory.getLogger(SimpleConsumer.class);

    public static void main(String[] args) {

        var consumerConfig = Map.<String, Object>of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.GROUP_ID_CONFIG, "demo-group-123",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, "1"
                // It will the consumer id and assign the partition equally when new consumer joined or removed
//                ,ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, RangeAssignorCooperativeStickyAssignor.class.getName()

                // It will pick the partition from the consumer which is consuming more consumer than others and assign it to the newly joined consumer
//                ,ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, CooperativeStickyAssignor.class.getName()
        );

        var option = ReceiverOptions.create(consumerConfig)
                .addAssignListener(collOfPartitions -> {
                    //will print partition number and its respective offset
                    collOfPartitions.forEach(par -> log.info("Partition: {}, assigned offset: {}", par.topicPartition().partition(), par.position()));
                    // will start from the current offset - 2 in partition number-2
                    collOfPartitions.stream().filter(par -> par.topicPartition().partition() == 2)
                            .findFirst().ifPresent(par -> par.seek(par.position() - 2));
                })
                .subscription(Pattern.compile("order.*"));

        KafkaReceiver.create(option).receive()
                .doOnNext(e -> log.info("Key: {} - Value: {}", e.key(), e.value()))
                .doOnNext(e -> e.headers().forEach(h ->
                        log.info("Header Key: {}, Value: {}", h.key(), new String(h.value(), StandardCharsets.UTF_8))
                ))
                .doOnNext(e -> e.receiverOffset().acknowledge())
                .subscribe();
    }
}
