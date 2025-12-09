package com.gohul.spring_reactive_kafka.Section3.retry;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverOptions;
import reactor.kafka.receiver.ReceiverRecord;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Random;

public class MyConsumerV3 {


    private static final Logger log = LoggerFactory.getLogger(MyConsumerV3.class);

    public static void main(String[] args) {

        var consumerConfig = Map.<String, Object>of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.GROUP_ID_CONFIG, "demo-group",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, "1"
        );

        var options = ReceiverOptions.create(consumerConfig)
                .subscription(List.of("order-event"));

        KafkaReceiver.create(options)
                .receive()
                .log()
                .concatMap(MyConsumerV3::process)
                .subscribe();

    }

    public static Mono<Void> process(ReceiverRecord<Object, Object> record){
        return Mono.just(record)
                .doOnNext(r -> {
                    if(r.key().equals("10"))
                        throw new RuntimeException("DB is down");
                    int index = new Random().nextInt(1, 10);
                    log.info("key: {}, index: {} value: {}", r.key(), index, r.value());
                    r.receiverOffset().acknowledge();
                })
                .retryWhen(getRetry())
                .doOnError(ex -> log.error(ex.getMessage()))
                .onErrorResume(IndexOutOfBoundsException.class, ex -> Mono.fromRunnable(() -> record.receiverOffset().acknowledge()))
                .then();

    }

    private static Retry getRetry(){
        return Retry.fixedDelay(3, Duration.ofSeconds(1))
                .filter(e -> e instanceof IndexOutOfBoundsException ieo)
                .onRetryExhaustedThrow((retryBackoffSpec, retrySignal) -> retrySignal.failure());
    }

}
