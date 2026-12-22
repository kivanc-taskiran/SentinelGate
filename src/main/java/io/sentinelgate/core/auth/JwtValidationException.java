package io.sentinelgate.core.auth;

/**
 * Thrown when a JWT cannot be parsed, fails HMAC-SHA256 signature verification, or is expired.
 */
public class JwtValidationException extends RuntimeException {

    public JwtValidationException(String message) {
        super(message);
    }

    public JwtValidationException(String message, Throwable cause) {
        super(message, cause);
    }
}
