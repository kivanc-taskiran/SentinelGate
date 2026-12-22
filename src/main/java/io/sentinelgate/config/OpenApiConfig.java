package io.sentinelgate.config;

import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Contact;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.info.License;
import io.swagger.v3.oas.models.security.SecurityScheme;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenApiConfig {

    @Bean
    public OpenAPI sentinelGateOpenAPI() {
        return new OpenAPI()
                .info(new Info()
                        .title("SentinelGate API Gateway & Traffic Control Plane")
                        .version("1.0.0")
                        .description("Java 21 + Spring Boot 3 resilient API gateway featuring Token Bucket & Sliding Window rate limiting, "
                                + "Circuit Breaker FSM, HMAC-SHA256 JWT verification, chaos injection, virtual-thread burst testing, and live SSE telemetry.")
                        .contact(new Contact()
                                .name("Kıvanç Mete Taşkıran")
                                .email("kivancmetetaskiran@gmail.com")
                                .url("https://github.com/kivanc-taskiran"))
                        .license(new License()
                                .name("MIT License")
                                .url("https://opensource.org/licenses/MIT")))
                .components(new Components()
                        .addSecuritySchemes("bearer-jwt", new SecurityScheme()
                                .type(SecurityScheme.Type.HTTP)
                                .scheme("bearer")
                                .bearerFormat("JWT")
                                .description("Mint a demo token via POST /api/auth/token")));
    }
}
