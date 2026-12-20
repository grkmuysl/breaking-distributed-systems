package com.gorkemuysal.loyalty;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;

import java.net.http.HttpResponse;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "loyalty.idempotency=check-then-act",
        "loyalty.redeem.processing-delay-ms=300"
})
@DirtiesContext
class CheckThenActIdempotencyTest {

    @LocalServerPort int port;
    @Autowired JdbcTemplate jdbc;
    @Autowired LoyaltyAccountRepository accountRepository;

    @Test
    void sequentialRetry_returnsFirstResponse() throws Exception {
        jdbc.update("INSERT INTO loyalty_accounts (user_id, points) VALUES ('alice', 100)");
        RedemptionClient client = new RedemptionClient(port);
        String key = UUID.randomUUID().toString();

        HttpResponse<String> first = client.redeem("alice", key, 30);
        HttpResponse<String> retry = client.redeem("alice", key, 30);

        assertThat(first.statusCode()).isEqualTo(201);
        assertThat(retry.body()).isEqualTo(first.body());     // aynı redemptionId: işlem tekrarlanmadı
        assertThat(accountRepository.findById("alice").orElseThrow().getPoints()).isEqualTo(70);
    }

    @Test
    void concurrentRequestsWithSameKey_pointsSpentTwice() throws Exception {
        jdbc.update("INSERT INTO loyalty_accounts (user_id, points) VALUES ('bob', 100)");
        RedemptionClient client = new RedemptionClient(port);

        List<HttpResponse<String>> responses = client.redeemTwiceConcurrently("bob", UUID.randomUUID().toString(), 30);
        responses.forEach(r -> System.out.println("check-then-act: " + r.statusCode() + " " + r.body()));

        assertThat(responses).allSatisfy(r -> assertThat(r.statusCode()).isEqualTo(201));
        assertThat(responses.get(0).body()).isNotEqualTo(responses.get(1).body());   // iki farklı redemptionId
        assertThat(accountRepository.findById("bob").orElseThrow().getPoints()).isEqualTo(40);   // 70 olmalıydı!
    }
}