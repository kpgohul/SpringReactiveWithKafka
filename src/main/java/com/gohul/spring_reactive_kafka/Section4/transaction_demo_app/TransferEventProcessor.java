package com.gohul.spring_reactive_kafka.Section4.transaction_demo_app;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderRecord;
import reactor.kafka.sender.SenderResult;

import java.time.Duration;
import java.util.function.Predicate;

public class TransferEventProcessor {

    private static final Logger log = LoggerFactory.getLogger(TransferEventConsumer.class);
    private final KafkaSender<String, String> sender;

    public TransferEventProcessor(KafkaSender<String, String> sender) {
        this.sender = sender;
    }

    public Flux<SenderResult<String>> process(Flux<TransferEvent> flux){
         return flux.concatMap(this::validate)
                .concatMap(this::sendTransaction);
    }

    private Mono<TransferEvent> validate(TransferEvent   event){
        return Mono.just(event)
                .filter(Predicate.not(e -> e.getKey().equals("5")))
                .switchIfEmpty(
                        Mono.<TransferEvent>fromRunnable(event.acknowledge())
                        .doFirst(() -> log.error("Validation Failed for the item: {}", event.getKey()))
                );

    }

    private Mono<SenderResult<String>> sendTransaction(TransferEvent event){
        var senderRecs = toSenderRecord(event);
        var manager = sender.transactionManager();

        return manager.begin()
                .then(sender.send(senderRecs)
                        .concatWith(Mono.delay(Duration.ofSeconds(1)).then(Mono.fromRunnable(event.acknowledge())))
                                .concatWith(manager.commit()).last()
                )
                .doOnError(ex -> log.error(ex.getMessage()))
                .onErrorResume(ex -> manager.abort());

    }

    private Flux<SenderRecord<String, String, String>> toSenderRecord(TransferEvent event){
        ProducerRecord<String, String> pr1 = new ProducerRecord<>("transaction-event", event.getKey(), "%s+%s".formatted(event.getToAccount(), event.getAmount()));
        ProducerRecord<String, String> pr2 = new ProducerRecord<>("transaction-event", event.getKey(), "%s-%s".formatted(event.getFromAccount(), event.getAmount()));
        SenderRecord<String, String, String> sr1 = SenderRecord.create(pr1, pr1.key());
        SenderRecord<String, String, String> sr2 = SenderRecord.create(pr2, pr2.key());

        return Flux.just(sr1, sr2);

    }


}
