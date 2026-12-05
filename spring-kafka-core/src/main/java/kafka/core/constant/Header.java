package kafka.core.constant;

/**
 * Standard header names automatically attached and read by the starter.
 */
public final class Header {

    public static final String CORRELATION_ID = "X-Correlation-Id";
    public static final String SOURCE_SERVICE = "X-Source-Service";
    public static final String PUBLISHED_AT = "X-Published-At";

    private Header() {
    }
}
