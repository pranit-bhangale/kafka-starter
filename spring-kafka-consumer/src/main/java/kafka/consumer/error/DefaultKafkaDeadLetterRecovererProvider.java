package kafka.consumer.error;

import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;

/**
 * Default {@link KafkaDeadLetterRecovererProvider} publishing unrecoverable records to a DLT topic.
 */
public class DefaultKafkaDeadLetterRecovererProvider implements KafkaDeadLetterRecovererProvider {

    private final KafkaOperations<?, ?> kafkaOperations;
    private final DeadLetterDestinationResolver destinationResolver;
    private final boolean includeExceptionHeaders;
    private final boolean verifyPartition;

    public DefaultKafkaDeadLetterRecovererProvider(
            KafkaOperations<?, ?> kafkaOperations,
            DeadLetterDestinationResolver destinationResolver,
            boolean includeExceptionHeaders,
            boolean verifyPartition
    ) {
        this.kafkaOperations = kafkaOperations;
        this.destinationResolver = destinationResolver;
        this.includeExceptionHeaders = includeExceptionHeaders;
        this.verifyPartition = verifyPartition;
    }

    @Override
    public ConsumerRecordRecoverer getRecoverer() {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaOperations, destinationResolver::resolve);
        recoverer.setAppendOriginalHeaders(true);
        recoverer.setVerifyPartition(verifyPartition);
        if (!includeExceptionHeaders) {
            recoverer.excludeHeader(
                    DeadLetterPublishingRecoverer.HeaderNames.HeadersToAdd.EX_STACKTRACE,
                    DeadLetterPublishingRecoverer.HeaderNames.HeadersToAdd.EX_MSG,
                    DeadLetterPublishingRecoverer.HeaderNames.HeadersToAdd.EXCEPTION,
                    DeadLetterPublishingRecoverer.HeaderNames.HeadersToAdd.EX_CAUSE
            );
        }
        return recoverer;
    }
}
