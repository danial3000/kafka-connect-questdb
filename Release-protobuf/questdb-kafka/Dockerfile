FROM confluentinc/cp-kafka-connect:latest

RUN confluent-hub install --no-prompt confluentinc/kafka-connect-protobuf-converter:latest

COPY kafka-questdb-connector-0.15.tar.gz /tmp/
RUN mkdir -p /usr/share/confluent-hub-components/questdb-connector \
    && tar -xzf /tmp/kafka-questdb-connector-0.15.tar.gz -C /usr/share/confluent-hub-components/questdb-connector
