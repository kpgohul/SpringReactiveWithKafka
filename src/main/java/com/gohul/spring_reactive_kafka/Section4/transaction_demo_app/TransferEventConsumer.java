package com.gohul.spring_reactive_kafka.Section4.transaction_demo_app;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverRecord;

public class TransferEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(TransferEventConsumer.class);
    private final KafkaReceiver<String, String> receiver;

    public TransferEventConsumer(KafkaReceiver<String, String> receiver) {
        this.receiver = receiver;
    }

    public Flux<TransferEvent> receive(){
        return receiver.receive()
                .doOnNext(rec -> log.info("Record Key: {}, Value: {}",rec.key(), rec.value()))
                .map(this::toTransferEvent);
    }

    private TransferEvent toTransferEvent(ReceiverRecord<String, String> receiverRecord){
        var parts = receiverRecord.value().split(",");
        Runnable runnable = receiverRecord.key().equals("6")? fail() : ack(receiverRecord);
        return new TransferEvent(
                receiverRecord.key(),
                parts[0],
                parts[1],
                parts[2],
                runnable
        );
    }

    private Runnable ack(ReceiverRecord<String , String> record){
        return () -> record.receiverOffset().acknowledge();
    }

    private Runnable fail(){
        return () -> {throw new RuntimeException("Failed to Acknowledge");};
    }
}
