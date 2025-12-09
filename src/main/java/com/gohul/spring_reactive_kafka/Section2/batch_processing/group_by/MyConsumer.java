package com.gohul.spring_reactive_kafka.Section2.batch_processing.group_by;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.GroupedFlux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverOptions;
import reactor.kafka.receiver.ReceiverRecord;

import java.time.Duration;
import java.util.List;
import java.util.Map;

public class MyConsumer {
    private static final Logger log = LoggerFactory.getLogger(MyConsumer.class);

    public static void main(String[] args) {

        var consumerConfig = Map.<String, Object>of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.GROUP_ID_CONFIG, "demo-group",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, "1"
        );

        var options = ReceiverOptions.<String, String>create(consumerConfig)
                .commitInterval(Duration.ofSeconds(1))
                .subscription(List.of("order-event"));

        KafkaReceiver.create(options)
                .receive()
                .groupBy(rec -> rec.partition() & 3)
                // another example(not recommended!) groupBy(r -> Integer.parseInt(r.key()) % 5)
                .flatMap(MyConsumer::batchProcess, 256) //Consume all flux parallelly //256(default) - refers the fluxes to execute parallelly
                .subscribe();

    }

    public static Mono<Void> batchProcess(GroupedFlux<Integer, ReceiverRecord<String, String>> record){

        return record
                .publishOn(Schedulers.boundedElastic()) // will create separate thread for process each batch
                .doFirst(() -> log.info("Partition: {}", record.key()))
                .doOnNext(receiverRecord -> log.info("key: {}, value: {}", receiverRecord.key(), receiverRecord.value()))
                .doOnNext(rec -> rec.receiverOffset().acknowledge())
                .then();

    }

}
