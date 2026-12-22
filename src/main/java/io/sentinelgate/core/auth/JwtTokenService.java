package io.sentinelgate.core.auth;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Lightweight, dependency-free HMAC-SHA256 (HS256) JWT issuer and verifier built directly
 * on {@link javax.crypto.Mac} with constant-time signature validation.
 */
@Service
public class JwtTokenService {

    private static final String HMAC_ALGORITHM = "HmacSHA256";
    private static final Base64.Encoder URL_ENCODER = Base64.getUrlEncoder().withoutPadding();
    private static final Base64.Decoder URL_DECODER = Base64.getUrlDecoder();
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};

    private final byte[] secretBytes;
    private final String issuer;
    private final long defaultTtlSeconds;
    private final ObjectMapper objectMapper;
    private final Clock clock;

    @Autowired
    public JwtTokenService(
            @Value("${sentinelgate.jwt.secret:sentinelgate-dev-hmac-sha256-secret-key-change-in-production-2026!}") String secret,
            @Value("${sentinelgate.jwt.issuer:sentinelgate-control-plane}") String issuer,
            @Value("${sentinelgate.jwt.default-ttl-seconds:3600}") long defaultTtlSeconds,
            ObjectMapper objectMapper
    ) {
        this(secret, issuer, defaultTtlSeconds, objectMapper, Clock.systemUTC());
    }

    public JwtTokenService(
            String secret,
            String issuer,
            long defaultTtlSeconds,
            ObjectMapper objectMapper,
            Clock clock
    ) {
        if (secret == null || secret.length() < 16) {
            throw new IllegalArgumentException("JWT secret must be at least 16 characters");
        }
        this.secretBytes = secret.getBytes(StandardCharsets.UTF_8);
        this.issuer = Objects.requireNonNull(issuer, "issuer must not be null");
        this.defaultTtlSeconds = defaultTtlSeconds;
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    /**
     * Issues a compact HS256-signed JWT using the configured default TTL.
     */
    public String issueToken(String subject, List<String> roles) {
        return issueToken(subject, roles, Duration.ofSeconds(defaultTtlSeconds));
    }

    /**
     * Issues a compact HS256-signed JWT with an explicit validity duration.
     */
    public String issueToken(String subject, List<String> roles, Duration ttl) {
        if (subject == null || subject.isBlank()) {
            throw new IllegalArgumentException("JWT subject must not be blank");
        }
        if (ttl == null || ttl.isZero() || ttl.isNegative()) {
            throw new IllegalArgumentException("JWT ttl must be positive");
        }

        Instant now = clock.instant();
        Instant expiresAt = now.plus(ttl);
        List<String> safeRoles = roles == null ? List.of("USER") : List.copyOf(roles);

        try {
            Map<String, Object> header = Map.of("alg", "HS256", "typ", "JWT");
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("sub", subject);
            payload.put("iss", issuer);
            payload.put("roles", safeRoles);
            payload.put("iat", now.getEpochSecond());
            payload.put("exp", expiresAt.getEpochSecond());

            String encodedHeader = URL_ENCODER.encodeToString(objectMapper.writeValueAsBytes(header));
            String encodedPayload = URL_ENCODER.encodeToString(objectMapper.writeValueAsBytes(payload));
            String signingInput = encodedHeader + "." + encodedPayload;
            String signature = URL_ENCODER.encodeToString(sign(signingInput));
            return signingInput + "." + signature;
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to serialize JWT", ex);
        }
    }

    /**
     * Verifies structure, HS256 signature (constant-time), and expiration claim.
     */
    public JwtClaims verifyToken(String rawToken) {
        if (rawToken == null || rawToken.isBlank()) {
            throw new JwtValidationException("Missing JWT token");
        }

        String token = rawToken.startsWith("Bearer ") ? rawToken.substring(7).trim() : rawToken.trim();
        String[] parts = token.split("\\.");
        if (parts.length != 3) {
            throw new JwtValidationException("Malformed JWT: expected 3 dot-separated segments");
        }

        String signingInput = parts[0] + "." + parts[1];
        byte[] expectedSignature = sign(signingInput);
        byte[] providedSignature;
        try {
            providedSignature = URL_DECODER.decode(parts[2]);
        } catch (IllegalArgumentException ex) {
            throw new JwtValidationException("Malformed JWT signature encoding", ex);
        }

        if (!MessageDigest.isEqual(expectedSignature, providedSignature)) {
            throw new JwtValidationException("Invalid JWT signature");
        }

        try {
            Map<String, Object> header = objectMapper.readValue(URL_DECODER.decode(parts[0]), MAP_TYPE);
            if (!"HS256".equals(header.get("alg"))) {
                throw new JwtValidationException("Unsupported JWT algorithm: " + header.get("alg"));
            }

            Map<String, Object> payload = objectMapper.readValue(URL_DECODER.decode(parts[1]), MAP_TYPE);
            Object subObj = payload.get("sub");
            Object expObj = payload.get("exp");
            if (!(subObj instanceof String subject) || subject.isBlank()) {
                throw new JwtValidationException("Missing 'sub' claim");
            }
            if (!(expObj instanceof Number expNum)) {
                throw new JwtValidationException("Missing 'exp' claim");
            }

            Instant expiresAt = Instant.ofEpochSecond(expNum.longValue());
            Instant now = clock.instant();
            if (!expiresAt.isAfter(now)) {
                throw new JwtValidationException("JWT expired at " + expiresAt);
            }

            Instant issuedAt = payload.get("iat") instanceof Number iatNum
                    ? Instant.ofEpochSecond(iatNum.longValue())
                    : Instant.EPOCH;

            String tokenIssuer = payload.get("iss") instanceof String iss ? iss : "";
            List<String> roles = extractRoles(payload.get("roles"));

            return new JwtClaims(subject, roles, tokenIssuer, issuedAt, expiresAt);
        } catch (JwtValidationException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new JwtValidationException("Malformed JWT payload", ex);
        }
    }

    private List<String> extractRoles(Object rawRoles) {
        if (rawRoles instanceof List<?> list) {
            return list.stream().map(String::valueOf).toList();
        }
        return List.of();
    }

    private byte[] sign(String signingInput) {
        try {
            Mac mac = Mac.getInstance(HMAC_ALGORITHM);
            mac.init(new SecretKeySpec(secretBytes, HMAC_ALGORITHM));
            return mac.doFinal(signingInput.getBytes(StandardCharsets.UTF_8));
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException("HMAC-SHA256 signing failed", ex);
        }
    }
}
