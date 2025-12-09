package com.gohul.spring_reactive_kafka.Section6.sasl_plain_security;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderOptions;
import reactor.kafka.sender.SenderRecord;

import java.time.Duration;
import java.util.Map;
import java.util.Random;
import java.util.UUID;

public class KafkaProducer {

    private static final Logger log = LoggerFactory.getLogger(KafkaProducer.class);

    public static void main(String[] args) {

        var producerConfig = Map.<String, Object>of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092",
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class,

                SaslConfigs.SASL_MECHANISM, "PLAIN",
                CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_PLAINTEXT",
                SaslConfigs.SASL_JAAS_CONFIG, "org.apache.kafka.common.security.plain.PlainLoginModule required serviceName=\"Kafka\" username=\"client\" password=\"client-secret\";"
        );


        var option = SenderOptions.<String, String>create(producerConfig);
//                .maxInFlight(1_000); // will create the back-pressure queue with the size of 1000!

        var flux = Flux.range(1, 100)
                .map(KafkaProducer::createSenderRecord)
                .map(val -> {
                    try {
                        Thread.sleep(Duration.ofSeconds(3));
                    }catch (Exception e){
                        log.info("Interrupted: {}", e.getMessage());
                    }
                    return val;
                });


        var sender = KafkaSender.create(option);
        long start = System.currentTimeMillis();
        sender.send(flux)
                .doOnNext(res -> log.info("Correlation-id: {}", res.correlationMetadata()))
                .doOnComplete(() -> {
                    log.info("Total Time Taken: {}", System.currentTimeMillis() - start);
                    sender.close();
                })
                .subscribe();

    }

    private static SenderRecord<String, String, String> createSenderRecord(Integer i){
        RecordHeaders header = new RecordHeaders();
        header.add("Client-id", String.valueOf(new Random().nextInt(100, 1000)).getBytes());
        header.add("Trace-id", UUID.randomUUID().toString().getBytes());

        var pr = new ProducerRecord<>("order-event", null, i.toString(), "Order-"+i, header);
        return SenderRecord.create(pr, pr.key());

    }
}
