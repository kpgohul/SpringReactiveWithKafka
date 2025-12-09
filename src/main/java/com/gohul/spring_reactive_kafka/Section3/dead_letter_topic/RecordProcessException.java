package com.gohul.spring_reactive_kafka.Section3.dead_letter_topic;

import reactor.kafka.receiver.ReceiverRecord;

public class RecordProcessException extends RuntimeException{

    private final ReceiverRecord<?, ?> receiverRecord;

    public RecordProcessException(ReceiverRecord<?, ?> record, Throwable throwable){
        super(throwable);
        receiverRecord = record;
    }

    @SuppressWarnings("unchecked")
    public <K, V> ReceiverRecord<K, V> getReceiverRecord() {
        return (ReceiverRecord<K, V>) receiverRecord;
    }
}
