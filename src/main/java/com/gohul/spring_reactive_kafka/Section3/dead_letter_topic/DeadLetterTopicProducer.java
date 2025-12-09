package com.gohul.spring_reactive_kafka.Section3.dead_letter_topic;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;
import reactor.kafka.receiver.ReceiverRecord;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderRecord;
import reactor.kafka.sender.SenderResult;
import reactor.util.retry.Retry;

import java.util.function.Function;

public class DeadLetterTopicProducer<K, V> {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterTopicProducer.class);
    private final KafkaSender<K, V> sender;
    private final Retry retrySpec;

    public DeadLetterTopicProducer(KafkaSender<K, V> sender, Retry retrySpec) {
        this.sender = sender;
        this.retrySpec = retrySpec;
    }

    public Mono<SenderResult<K>> produce(ReceiverRecord<K, V> receiverRecord){
        var senderRec = toSenderRecord(receiverRecord);
        return sender.send(Mono.just(senderRec)).next();
    }

    private SenderRecord<K, V, K> toSenderRecord(ReceiverRecord<K, V> receiverRecord){
        var producerRec = new ProducerRecord<K, V>(
                receiverRecord.topic() + "-dlt",
                receiverRecord.key(),
                receiverRecord.value()
        );
        return SenderRecord.create(producerRec, producerRec.key());
    }

    public Function<Mono<ReceiverRecord<K, V>>, Mono<Void>> processRecordWithErrorHAndler(){
        return receiverRecordMono -> receiverRecordMono
                .retryWhen(this.retrySpec)
                .onErrorMap(ex -> ex.getCause() instanceof RecordProcessException e, Throwable::getCause)
                .doOnError(ex -> log.error(ex.getMessage()))
                .onErrorResume(RecordProcessException.class, ex -> produce(ex.getReceiverRecord())
                        .then(Mono.fromRunnable(() -> ex.getReceiverRecord().receiverOffset().acknowledge())))
                .then();
    }
}
