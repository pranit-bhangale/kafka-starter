package kafka.core.client;

import java.util.concurrent.CompletableFuture;

public interface ConsumerSubscription extends AutoCloseable {

    String subscriptionId();

    String topic();

    String groupId();

    boolean isRunning();

    void pause();

    void resume();

    CompletableFuture<Void> stopAsync();

    @Override
    default void close() {
        stop();
    }

    void stop();
}
