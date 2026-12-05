package kafka.core.exception;

public class KafkaConsumeException extends KafkaStarterException {

    private final String topic;
    private final int partition;
    private final long offset;

    public KafkaConsumeException(String topic, int partition, long offset, String message, Throwable cause) {
        super(message, cause);
        this.topic = topic;
        this.partition = partition;
        this.offset = offset;
    }

    public String getTopic() {
        return topic;
    }

    public int getPartition() {
        return partition;
    }

    public long getOffset() {
        return offset;
    }
}
