package io.sentinelgate.core.auth;

import java.time.Instant;
import java.util.List;

/**
 * Verified claims extracted from an HMAC-SHA256 signed JWT.
 */
public record JwtClaims(
        String subject,
        List<String> roles,
        String issuer,
        Instant issuedAt,
        Instant expiresAt
) {
}
