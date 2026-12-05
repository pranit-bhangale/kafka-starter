package kafka.autoconfigure.properties;

import kafka.consumer.error.DefaultBackOffFactory;
import kafka.core.model.SerializationFormat;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.kafka.listener.ContainerProperties;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Configuration properties for Spring Kafka Starter.
 */
@ConfigurationProperties(prefix = "kafka.starter")
public class KafkaProperties {

    private final SecurityProperties security = new SecurityProperties();
    private final SslProperties ssl = new SslProperties();
    private final AdminProperties admin = new AdminProperties();
    private final ProducerProperties producer = new ProducerProperties();
    private final ConsumerProperties consumer = new ConsumerProperties();
    private boolean enabled = true;
    private List<String> bootstrapServers = new ArrayList<>(List.of("localhost:9092"));
    private String clientId;
    private boolean virtualThreads = true;
    private boolean observationEnabled = true;
    private Map<String, TopicProperties> topics = new LinkedHashMap<>();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public List<String> getBootstrapServers() {
        return bootstrapServers;
    }

    public void setBootstrapServers(List<String> bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    public String getClientId() {
        return clientId;
    }

    public void setClientId(String clientId) {
        this.clientId = clientId;
    }

    public boolean isVirtualThreads() {
        return virtualThreads;
    }

    public void setVirtualThreads(boolean virtualThreads) {
        this.virtualThreads = virtualThreads;
    }

    public boolean isObservationEnabled() {
        return observationEnabled;
    }

    public void setObservationEnabled(boolean observationEnabled) {
        this.observationEnabled = observationEnabled;
    }

    public SecurityProperties getSecurity() {
        return security;
    }

    public SslProperties getSsl() {
        return ssl;
    }

    public AdminProperties getAdmin() {
        return admin;
    }

    public Map<String, TopicProperties> getTopics() {
        return topics;
    }

    public void setTopics(Map<String, TopicProperties> topics) {
        this.topics = topics;
    }

    public ProducerProperties getProducer() {
        return producer;
    }

    public ConsumerProperties getConsumer() {
        return consumer;
    }

    public enum RetryMode {
        BLOCKING,
        NON_BLOCKING
    }

    public static class SecurityProperties {
        private String protocol;
        private String saslMechanism;
        private String saslJaasConfig;

        public String getProtocol() {
            return protocol;
        }

        public void setProtocol(String protocol) {
            this.protocol = protocol;
        }

        public String getSaslMechanism() {
            return saslMechanism;
        }

        public void setSaslMechanism(String saslMechanism) {
            this.saslMechanism = saslMechanism;
        }

        public String getSaslJaasConfig() {
            return saslJaasConfig;
        }

        public void setSaslJaasConfig(String saslJaasConfig) {
            this.saslJaasConfig = saslJaasConfig;
        }
    }

    public static class SslProperties {
        private String bundle;
        private String keyStoreLocation;
        private String keyStorePassword;
        private String keyStoreType;
        private String keyPassword;
        private String trustStoreLocation;
        private String trustStorePassword;
        private String trustStoreType;
        private String protocol;
        private String endpointIdentificationAlgorithm;

        public String getBundle() {
            return bundle;
        }

        public void setBundle(String bundle) {
            this.bundle = bundle;
        }

        public String getKeyStoreLocation() {
            return keyStoreLocation;
        }

        public void setKeyStoreLocation(String keyStoreLocation) {
            this.keyStoreLocation = keyStoreLocation;
        }

        public String getKeyStorePassword() {
            return keyStorePassword;
        }

        public void setKeyStorePassword(String keyStorePassword) {
            this.keyStorePassword = keyStorePassword;
        }

        public String getKeyStoreType() {
            return keyStoreType;
        }

        public void setKeyStoreType(String keyStoreType) {
            this.keyStoreType = keyStoreType;
        }

        public String getKeyPassword() {
            return keyPassword;
        }

        public void setKeyPassword(String keyPassword) {
            this.keyPassword = keyPassword;
        }

        public String getTrustStoreLocation() {
            return trustStoreLocation;
        }

        public void setTrustStoreLocation(String trustStoreLocation) {
            this.trustStoreLocation = trustStoreLocation;
        }

        public String getTrustStorePassword() {
            return trustStorePassword;
        }

        public void setTrustStorePassword(String trustStorePassword) {
            this.trustStorePassword = trustStorePassword;
        }

        public String getTrustStoreType() {
            return trustStoreType;
        }

        public void setTrustStoreType(String trustStoreType) {
            this.trustStoreType = trustStoreType;
        }

        public String getProtocol() {
            return protocol;
        }

        public void setProtocol(String protocol) {
            this.protocol = protocol;
        }

        public String getEndpointIdentificationAlgorithm() {
            return endpointIdentificationAlgorithm;
        }

        public void setEndpointIdentificationAlgorithm(String endpointIdentificationAlgorithm) {
            this.endpointIdentificationAlgorithm = endpointIdentificationAlgorithm;
        }
    }

    public static class AdminProperties {
        private boolean enabled = true;
        private boolean autoCreateTopics = true;
        private boolean failFast = false;
        private int defaultPartitions = 1;
        private short defaultReplicas = 1;
        private Map<String, String> defaultTopicConfigs = new LinkedHashMap<>();
        private Map<String, String> properties = new LinkedHashMap<>();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public boolean isAutoCreateTopics() {
            return autoCreateTopics;
        }

        public void setAutoCreateTopics(boolean autoCreateTopics) {
            this.autoCreateTopics = autoCreateTopics;
        }

        public boolean isFailFast() {
            return failFast;
        }

        public void setFailFast(boolean failFast) {
            this.failFast = failFast;
        }

        public int getDefaultPartitions() {
            return defaultPartitions;
        }

        public void setDefaultPartitions(int defaultPartitions) {
            this.defaultPartitions = defaultPartitions;
        }

        public short getDefaultReplicas() {
            return defaultReplicas;
        }

        public void setDefaultReplicas(short defaultReplicas) {
            this.defaultReplicas = defaultReplicas;
        }

        public Map<String, String> getDefaultTopicConfigs() {
            return defaultTopicConfigs;
        }

        public void setDefaultTopicConfigs(Map<String, String> defaultTopicConfigs) {
            this.defaultTopicConfigs = defaultTopicConfigs;
        }

        public Map<String, String> getProperties() {
            return properties;
        }

        public void setProperties(Map<String, String> properties) {
            this.properties = properties;
        }
    }

    public static class TopicProperties {
        private String name;
        private int partitions = 1;
        private short replicas = 1;
        private SerializationFormat keySerialization = SerializationFormat.STRING;
        private SerializationFormat valueSerialization = SerializationFormat.JSON;
        private Class<?> keyType;
        private Class<?> valueType;
        private boolean dltEnabled = true;
        private int dltPartitions = 1;
        private Map<String, String> configs = new LinkedHashMap<>();

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public int getPartitions() {
            return partitions;
        }

        public void setPartitions(int partitions) {
            this.partitions = partitions;
        }

        public short getReplicas() {
            return replicas;
        }

        public void setReplicas(short replicas) {
            this.replicas = replicas;
        }

        public SerializationFormat getKeySerialization() {
            return keySerialization;
        }

        public void setKeySerialization(SerializationFormat keySerialization) {
            this.keySerialization = keySerialization;
        }

        public SerializationFormat getValueSerialization() {
            return valueSerialization;
        }

        public void setValueSerialization(SerializationFormat valueSerialization) {
            this.valueSerialization = valueSerialization;
        }

        public Class<?> getKeyType() {
            return keyType;
        }

        public void setKeyType(Class<?> keyType) {
            this.keyType = keyType;
        }

        public Class<?> getValueType() {
            return valueType;
        }

        public void setValueType(Class<?> valueType) {
            this.valueType = valueType;
        }

        public boolean isDltEnabled() {
            return dltEnabled;
        }

        public void setDltEnabled(boolean dltEnabled) {
            this.dltEnabled = dltEnabled;
        }

        public int getDltPartitions() {
            return dltPartitions;
        }

        public void setDltPartitions(int dltPartitions) {
            this.dltPartitions = dltPartitions;
        }

        public Map<String, String> getConfigs() {
            return configs;
        }

        public void setConfigs(Map<String, String> configs) {
            this.configs = configs;
        }
    }

    public static class ProducerProperties {
        private boolean enabled = true;
        private String acks = "all";
        private int retries = Integer.MAX_VALUE;
        private boolean idempotence = true;
        private String compressionType = "lz4";
        private int batchSize = 32768;
        private int lingerMs = 10;
        private Duration sendTimeout = Duration.ofSeconds(30);
        private SerializationFormat keySerialization = SerializationFormat.STRING;
        private SerializationFormat valueSerialization = SerializationFormat.JSON;
        private boolean addTypeHeaders = true;
        private Map<String, String> properties = new LinkedHashMap<>();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getAcks() {
            return acks;
        }

        public void setAcks(String acks) {
            this.acks = acks;
        }

        public int getRetries() {
            return retries;
        }

        public void setRetries(int retries) {
            this.retries = retries;
        }

        public boolean isIdempotence() {
            return idempotence;
        }

        public void setIdempotence(boolean idempotence) {
            this.idempotence = idempotence;
        }

        public String getCompressionType() {
            return compressionType;
        }

        public void setCompressionType(String compressionType) {
            this.compressionType = compressionType;
        }

        public int getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(int batchSize) {
            this.batchSize = batchSize;
        }

        public int getLingerMs() {
            return lingerMs;
        }

        public void setLingerMs(int lingerMs) {
            this.lingerMs = lingerMs;
        }

        public Duration getSendTimeout() {
            return sendTimeout;
        }

        public void setSendTimeout(Duration sendTimeout) {
            this.sendTimeout = sendTimeout;
        }

        public SerializationFormat getKeySerialization() {
            return keySerialization;
        }

        public void setKeySerialization(SerializationFormat keySerialization) {
            this.keySerialization = keySerialization;
        }

        public SerializationFormat getValueSerialization() {
            return valueSerialization;
        }

        public void setValueSerialization(SerializationFormat valueSerialization) {
            this.valueSerialization = valueSerialization;
        }

        public boolean isAddTypeHeaders() {
            return addTypeHeaders;
        }

        public void setAddTypeHeaders(boolean addTypeHeaders) {
            this.addTypeHeaders = addTypeHeaders;
        }

        public Map<String, String> getProperties() {
            return properties;
        }

        public void setProperties(Map<String, String> properties) {
            this.properties = properties;
        }
    }

    public static class ConsumerProperties {
        private final RetryProperties retry = new RetryProperties();
        private final DltProperties dlt = new DltProperties();
        private boolean enabled = true;
        private String groupId;
        private String autoOffsetReset = "earliest";
        private ContainerProperties.AckMode ackMode = ContainerProperties.AckMode.RECORD;
        private int concurrency = 3;
        private Duration asyncHandlerTimeout = Duration.ofSeconds(60);
        private Duration maxPollInterval = Duration.ofMinutes(5);
        private int maxPollRecords = 500;
        private Duration sessionTimeout = Duration.ofSeconds(45);
        private Duration heartbeatInterval = Duration.ofSeconds(3);
        private String partitionAssignmentStrategy = "org.apache.kafka.clients.consumer.CooperativeStickyAssignor";
        private SerializationFormat keyDeserialization = SerializationFormat.STRING;
        private SerializationFormat valueDeserialization = SerializationFormat.JSON;
        private boolean errorHandlingDeserializer = true;
        private List<String> trustedPackages = new ArrayList<>(List.of("*"));
        private Map<String, String> properties = new LinkedHashMap<>();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getGroupId() {
            return groupId;
        }

        public void setGroupId(String groupId) {
            this.groupId = groupId;
        }

        public String getAutoOffsetReset() {
            return autoOffsetReset;
        }

        public void setAutoOffsetReset(String autoOffsetReset) {
            this.autoOffsetReset = autoOffsetReset;
        }

        public ContainerProperties.AckMode getAckMode() {
            return ackMode;
        }

        public void setAckMode(ContainerProperties.AckMode ackMode) {
            this.ackMode = ackMode;
        }

        public int getConcurrency() {
            return concurrency;
        }

        public void setConcurrency(int concurrency) {
            this.concurrency = concurrency;
        }

        public Duration getAsyncHandlerTimeout() {
            return asyncHandlerTimeout;
        }

        public void setAsyncHandlerTimeout(Duration asyncHandlerTimeout) {
            this.asyncHandlerTimeout = asyncHandlerTimeout;
        }

        public Duration getMaxPollInterval() {
            return maxPollInterval;
        }

        public void setMaxPollInterval(Duration maxPollInterval) {
            this.maxPollInterval = maxPollInterval;
        }

        public int getMaxPollRecords() {
            return maxPollRecords;
        }

        public void setMaxPollRecords(int maxPollRecords) {
            this.maxPollRecords = maxPollRecords;
        }

        public Duration getSessionTimeout() {
            return sessionTimeout;
        }

        public void setSessionTimeout(Duration sessionTimeout) {
            this.sessionTimeout = sessionTimeout;
        }

        public Duration getHeartbeatInterval() {
            return heartbeatInterval;
        }

        public void setHeartbeatInterval(Duration heartbeatInterval) {
            this.heartbeatInterval = heartbeatInterval;
        }

        public String getPartitionAssignmentStrategy() {
            return partitionAssignmentStrategy;
        }

        public void setPartitionAssignmentStrategy(String partitionAssignmentStrategy) {
            this.partitionAssignmentStrategy = partitionAssignmentStrategy;
        }

        public SerializationFormat getKeyDeserialization() {
            return keyDeserialization;
        }

        public void setKeyDeserialization(SerializationFormat keyDeserialization) {
            this.keyDeserialization = keyDeserialization;
        }

        public SerializationFormat getValueDeserialization() {
            return valueDeserialization;
        }

        public void setValueDeserialization(SerializationFormat valueDeserialization) {
            this.valueDeserialization = valueDeserialization;
        }

        public boolean isErrorHandlingDeserializer() {
            return errorHandlingDeserializer;
        }

        public void setErrorHandlingDeserializer(boolean errorHandlingDeserializer) {
            this.errorHandlingDeserializer = errorHandlingDeserializer;
        }

        public List<String> getTrustedPackages() {
            return trustedPackages;
        }

        public void setTrustedPackages(List<String> trustedPackages) {
            this.trustedPackages = trustedPackages;
        }

        public RetryProperties getRetry() {
            return retry;
        }

        public DltProperties getDlt() {
            return dlt;
        }

        public Map<String, String> getProperties() {
            return properties;
        }

        public void setProperties(Map<String, String> properties) {
            this.properties = properties;
        }
    }

    public static class RetryProperties {
        private final BackoffProperties backoff = new BackoffProperties();
        private boolean enabled = true;
        private RetryMode mode = RetryMode.BLOCKING;
        private int maxAttempts = 3;
        private List<Class<? extends Exception>> nonRetryableExceptions = new ArrayList<>();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public RetryMode getMode() {
            return mode;
        }

        public void setMode(RetryMode mode) {
            this.mode = mode;
        }

        public int getMaxAttempts() {
            return maxAttempts;
        }

        public void setMaxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
        }

        public BackoffProperties getBackoff() {
            return backoff;
        }

        public List<Class<? extends Exception>> getNonRetryableExceptions() {
            return nonRetryableExceptions;
        }

        public void setNonRetryableExceptions(List<Class<? extends Exception>> nonRetryableExceptions) {
            this.nonRetryableExceptions = nonRetryableExceptions;
        }
    }

    public static class BackoffProperties {
        private DefaultBackOffFactory.Strategy strategy = DefaultBackOffFactory.Strategy.EXPONENTIAL;
        private Duration initialInterval = Duration.ofSeconds(1);
        private double multiplier = 2.0;
        private Duration maxInterval = Duration.ofSeconds(30);
        private double jitter = 0.1;

        public DefaultBackOffFactory.Strategy getStrategy() {
            return strategy;
        }

        public void setStrategy(DefaultBackOffFactory.Strategy strategy) {
            this.strategy = strategy;
        }

        public Duration getInitialInterval() {
            return initialInterval;
        }

        public void setInitialInterval(Duration initialInterval) {
            this.initialInterval = initialInterval;
        }

        public double getMultiplier() {
            return multiplier;
        }

        public void setMultiplier(double multiplier) {
            this.multiplier = multiplier;
        }

        public Duration getMaxInterval() {
            return maxInterval;
        }

        public void setMaxInterval(Duration maxInterval) {
            this.maxInterval = maxInterval;
        }

        public double getJitter() {
            return jitter;
        }

        public void setJitter(double jitter) {
            this.jitter = jitter;
        }
    }

    public static class DltProperties {
        private boolean enabled = true;
        private String suffix = ".dlt";
        private int partitions = 1;
        private boolean includeExceptionHeaders = true;
        private boolean verifyPartition = false;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getSuffix() {
            return suffix;
        }

        public void setSuffix(String suffix) {
            this.suffix = suffix;
        }

        public int getPartitions() {
            return partitions;
        }

        public void setPartitions(int partitions) {
            this.partitions = partitions;
        }

        public boolean isIncludeExceptionHeaders() {
            return includeExceptionHeaders;
        }

        public void setIncludeExceptionHeaders(boolean includeExceptionHeaders) {
            this.includeExceptionHeaders = includeExceptionHeaders;
        }

        public boolean isVerifyPartition() {
            return verifyPartition;
        }

        public void setVerifyPartition(boolean verifyPartition) {
            this.verifyPartition = verifyPartition;
        }
    }
}
