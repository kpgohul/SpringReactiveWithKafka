FROM eclipse-temurin:17-jre-focal

# Use the latest Kafka 4.1.1 binary
ADD https://dlcdn.apache.org/kafka/4.1.1/kafka_2.13-4.1.1.tgz kafka.tgz

RUN tar -xvzf kafka.tgz \
    && rm kafka.tgz \
    && mv /kafka_2.13-4.1.1 /kafka

ENV PATH=${PATH}:/kafka/bin

WORKDIR /learning

ADD runner.sh runner.sh

CMD ["sh", "runner.sh"]
