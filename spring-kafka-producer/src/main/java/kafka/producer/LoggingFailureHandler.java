package kafka.producer;

import kafka.core.model.MessageEnvelope;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class LoggingFailureHandler<K, V> implements ProducerFailureHandler<K, V> {

    private static final Logger log = LoggerFactory.getLogger(LoggingFailureHandler.class);

    @Override
    public void handleFailure(MessageEnvelope<K, V> envelope, ProducerRecord<K, V> record, Throwable cause) {
        log.error("Failed to publish Kafka record to topic: ['{}'], partition: ['{}'], key: ['{}'] : {}",
                record.topic(), record.partition(), record.key(), cause.getMessage(), cause);
    }
}
