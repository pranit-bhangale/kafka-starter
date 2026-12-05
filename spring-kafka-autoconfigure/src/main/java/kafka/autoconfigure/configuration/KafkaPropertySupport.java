package kafka.autoconfigure.configuration;

import kafka.autoconfigure.properties.KafkaProperties;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.ssl.SslBundle;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.core.env.Environment;

import java.util.List;
import java.util.Map;

/**
 * Shared resolution helpers for environment-specific defaults (bootstrap servers, client ID,
 * group ID, SASL security, and SSL/mTLS / Spring Boot {@link SslBundles}).
 */
final class KafkaPropertySupport {

    private static final String DEFAULT_BOOTSTRAP_SERVER = "localhost:9092";
    private static final String DEFAULT_CLIENT_ID = "kafka-starter-client";
    private static final String DEFAULT_GROUP_ID = "default-consumer-group";
    private static final String SSL_BUNDLE_ENGINE_FACTORY = "org.springframework.boot.kafka.autoconfigure.SslBundleSslEngineFactory";

    private KafkaPropertySupport() {
    }

    static String resolveGroupId(KafkaProperties properties, Environment environment) {
        String starterGroup = properties.getConsumer().getGroupId();
        if (hasText(starterGroup)) return starterGroup;
        String springGroup = environment.getProperty("spring.kafka.consumer.group-id");
        if (hasText(springGroup)) return springGroup;
        String appName = environment.getProperty("spring.application.name");
        if (hasText(appName)) return appName + "-group";
        return DEFAULT_GROUP_ID;
    }

    private static boolean hasText(@Nullable String value) {
        return value != null && !value.isBlank();
    }

    static void applyCommonClientProperties(
            Map<String, Object> configs, KafkaProperties properties,
            Environment environment, @Nullable SslBundles sslBundles, String clientIdSuffix
    ) {
        configs.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, String.join(",", resolveBootstrapServers(properties, environment)));
        configs.put(CommonClientConfigs.CLIENT_ID_CONFIG, resolveClientId(properties, environment) + clientIdSuffix);
        applySecurityAndSslProperties(configs, properties, environment, sslBundles);
    }

    static List<String> resolveBootstrapServers(KafkaProperties properties, Environment environment) {
        String explicitStarter = environment.getProperty("kafka.starter.bootstrap-servers");
        if (explicitStarter != null && !explicitStarter.isBlank()) return properties.getBootstrapServers();
        String springBootstrap = environment.getProperty("spring.kafka.bootstrap-servers");
        if (springBootstrap != null && !springBootstrap.isBlank()) return List.of(springBootstrap.split("\\s*,\\s*"));
        List<String> configured = properties.getBootstrapServers();
        if (configured != null && !configured.isEmpty()) return configured;
        return List.of(DEFAULT_BOOTSTRAP_SERVER);
    }

    static String resolveClientId(KafkaProperties properties, Environment environment) {
        if (hasText(properties.getClientId())) return properties.getClientId();
        String springClientId = environment.getProperty("spring.kafka.client-id");
        if (hasText(springClientId)) return springClientId;
        String appName = environment.getProperty("spring.application.name");
        if (hasText(appName)) return appName;
        return DEFAULT_CLIENT_ID;
    }

    static void applySecurityAndSslProperties(
            Map<String, Object> configs, KafkaProperties properties,
            Environment environment, @Nullable SslBundles sslBundles
    ) {
        KafkaProperties.SecurityProperties security = properties.getSecurity();
        String protocol = hasText(security.getProtocol())
                ? security.getProtocol() : environment.getProperty("spring.kafka.security.protocol");
        putIfText(configs, CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, protocol);
        putIfText(configs, SaslConfigs.SASL_MECHANISM, security.getSaslMechanism());
        putIfText(configs, SaslConfigs.SASL_JAAS_CONFIG, security.getSaslJaasConfig());
        KafkaProperties.SslProperties ssl = properties.getSsl();
        String bundleName = hasText(ssl.getBundle())
                ? ssl.getBundle() : environment.getProperty("spring.kafka.ssl.bundle");
        if (hasText(bundleName)) {
            if (sslBundles == null) {
                throw new IllegalStateException("SSL bundle '" + bundleName + "' configured, but no SslBundles bean is available");
            }
            SslBundle bundle = sslBundles.getBundle(bundleName);
            configs.put(SslConfigs.SSL_ENGINE_FACTORY_CLASS_CONFIG, SSL_BUNDLE_ENGINE_FACTORY);
            configs.put(SslBundle.class.getName(), bundle);
            return;
        }
        putIfText(configs, SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, ssl.getKeyStoreLocation());
        putIfText(configs, SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, ssl.getKeyStorePassword());
        putIfText(configs, SslConfigs.SSL_KEYSTORE_TYPE_CONFIG, ssl.getKeyStoreType());
        putIfText(configs, SslConfigs.SSL_KEY_PASSWORD_CONFIG, ssl.getKeyPassword());
        putIfText(configs, SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, ssl.getTrustStoreLocation());
        putIfText(configs, SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, ssl.getTrustStorePassword());
        putIfText(configs, SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, ssl.getTrustStoreType());
        putIfText(configs, SslConfigs.SSL_PROTOCOL_CONFIG, ssl.getProtocol());
        if (ssl.getEndpointIdentificationAlgorithm() != null) {
            configs.put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, ssl.getEndpointIdentificationAlgorithm());
        }
    }

    private static void putIfText(Map<String, Object> configs, String key, @Nullable String value) {
        if (hasText(value)) configs.put(key, value);
    }
}
