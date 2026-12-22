package io.sentinelgate;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class SentinelGateApplication {

    public static void main(String[] args) {
        SpringApplication.run(SentinelGateApplication.class, args);
    }
}
