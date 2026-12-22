package io.sentinelgate.core.auth;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JwtTokenServiceTest {

    private static final String TEST_SECRET = "sentinelgate-unit-test-hmac-sha256-secret-key-2026";
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void issuesAndVerifiesValidHs256TokenWithBearerPrefix() {
        Instant fixedNow = Instant.parse("2026-06-01T12:00:00Z");
        JwtTokenService service = new JwtTokenService(
                TEST_SECRET,
                "sentinelgate-test",
                3600L,
                objectMapper,
                Clock.fixed(fixedNow, ZoneOffset.UTC)
        );

        String token = service.issueToken("alice", List.of("ADMIN", "PAYMENTS"));
        assertThat(token.split("\\.")).hasSize(3);

        JwtClaims claims = service.verifyToken("Bearer " + token);
        assertThat(claims.subject()).isEqualTo("alice");
        assertThat(claims.roles()).containsExactly("ADMIN", "PAYMENTS");
        assertThat(claims.issuer()).isEqualTo("sentinelgate-test");
        assertThat(claims.issuedAt()).isEqualTo(fixedNow);
        assertThat(claims.expiresAt()).isEqualTo(fixedNow.plusSeconds(3600L));
    }

    @Test
    void rejectsTamperedPayloadOrWrongSecret() {
        Instant fixedNow = Instant.parse("2026-06-01T12:00:00Z");
        Clock clock = Clock.fixed(fixedNow, ZoneOffset.UTC);

        JwtTokenService issuer = new JwtTokenService(TEST_SECRET, "iss", 600L, objectMapper, clock);
        JwtTokenService wrongSecretVerifier = new JwtTokenService(
                "different-hmac-sha256-secret-key-for-testing-999",
                "iss",
                600L,
                objectMapper,
                clock
        );

        String token = issuer.issueToken("bob", List.of("USER"));
        assertThatThrownBy(() -> wrongSecretVerifier.verifyToken(token))
                .isInstanceOf(JwtValidationException.class)
                .hasMessageContaining("Invalid JWT signature");

        // Flip a character in the payload segment
        String[] parts = token.split("\\.");
        char flipped = parts[1].charAt(0) == 'A' ? 'B' : 'A';
        String tampered = parts[0] + "." + flipped + parts[1].substring(1) + "." + parts[2];

        assertThatThrownBy(() -> issuer.verifyToken(tampered))
                .isInstanceOf(JwtValidationException.class)
                .hasMessageContaining("Invalid JWT signature");
    }

    @Test
    void rejectsExpiredMissingAndMalformedTokens() {
        Instant issuedAt = Instant.parse("2026-06-01T12:00:00Z");
        JwtTokenService issuer = new JwtTokenService(
                TEST_SECRET, "iss", 60L, objectMapper, Clock.fixed(issuedAt, ZoneOffset.UTC)
        );
        String token = issuer.issueToken("charlie", List.of("USER"), Duration.ofSeconds(30));

        JwtTokenService laterVerifier = new JwtTokenService(
                TEST_SECRET, "iss", 60L, objectMapper, Clock.fixed(issuedAt.plusSeconds(31), ZoneOffset.UTC)
        );
        assertThatThrownBy(() -> laterVerifier.verifyToken(token))
                .isInstanceOf(JwtValidationException.class)
                .hasMessageContaining("expired");

        assertThatThrownBy(() -> laterVerifier.verifyToken(null))
                .isInstanceOf(JwtValidationException.class);
        assertThatThrownBy(() -> laterVerifier.verifyToken("not-a-jwt"))
                .isInstanceOf(JwtValidationException.class);
    }

    @Test
    void rejectsWeakSecretOrInvalidIssuanceArgs() {
        assertThatThrownBy(() -> new JwtTokenService("short", "iss", 60L, objectMapper, Clock.systemUTC()))
                .isInstanceOf(IllegalArgumentException.class);

        JwtTokenService service = new JwtTokenService(TEST_SECRET, "iss", 60L, objectMapper, Clock.systemUTC());
        assertThatThrownBy(() -> service.issueToken(" ", List.of("USER")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> service.issueToken("user", List.of("USER"), Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
