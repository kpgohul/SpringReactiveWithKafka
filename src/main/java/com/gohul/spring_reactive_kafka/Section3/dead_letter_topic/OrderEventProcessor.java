package com.gohul.spring_reactive_kafka.Section3.dead_letter_topic;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;
import reactor.kafka.receiver.ReceiverRecord;

public class OrderEventProcessor {
    private static final Logger log = LoggerFactory.getLogger(OrderEventProcessor.class);
    private final DeadLetterTopicProducer<String, String> deadLetterTopicProducer;

    public OrderEventProcessor(DeadLetterTopicProducer<String, String> deadLetterTopicProducer) {
        this.deadLetterTopicProducer = deadLetterTopicProducer;
    }

    public Mono<Void> process(ReceiverRecord<String, String> record){
        return Mono.just(record)
                .doOnNext(rec -> {
                    if(rec.key().endsWith("0")) throw new RuntimeException("Process Failed!");
                    log.info("Key: {} Value: {}", rec.key(), rec.value());
                    rec.receiverOffset().acknowledge();
                })
                .onErrorMap(ex -> new RecordProcessException(record, ex))
                .transform(deadLetterTopicProducer.processRecordWithErrorHAndler());
    }

}
