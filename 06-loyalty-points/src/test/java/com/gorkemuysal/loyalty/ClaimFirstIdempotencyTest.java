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
        "loyalty.idempotency=claim-first",
        "loyalty.redeem.processing-delay-ms=300"
})
@DirtiesContext
class ClaimFirstIdempotencyTest {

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
        assertThat(retry.body()).isEqualTo(first.body());
        assertThat(accountRepository.findById("alice").orElseThrow().getPoints()).isEqualTo(70);
    }

    @Test
    void concurrentRequestsWithSameKey_pointsSpentOnce() throws Exception {
        jdbc.update("INSERT INTO loyalty_accounts (user_id, points) VALUES ('bob', 100)");
        RedemptionClient client = new RedemptionClient(port);

        long start = System.currentTimeMillis();
        List<HttpResponse<String>> responses = client.redeemTwiceConcurrently("bob", UUID.randomUUID().toString(), 30);
        System.out.println("claim-first: both responses in " + (System.currentTimeMillis() - start) + " ms");
        responses.forEach(r -> System.out.println("claim-first: " + r.statusCode() + " " + r.body()));

        assertThat(responses).allSatisfy(r -> assertThat(r.statusCode()).isEqualTo(201));
        assertThat(responses.get(0).body()).isEqualTo(responses.get(1).body());   // ikisi de aynı yanıt
        assertThat(accountRepository.findById("bob").orElseThrow().getPoints()).isEqualTo(70);
    }

    @Test
    void sameKeyDifferentRequest_rejected() throws Exception {
        jdbc.update("INSERT INTO loyalty_accounts (user_id, points) VALUES ('carol', 100)");
        RedemptionClient client = new RedemptionClient(port);
        String key = UUID.randomUUID().toString();

        client.redeem("carol", key, 30);
        HttpResponse<String> reused = client.redeem("carol", key, 50);

        assertThat(reused.statusCode()).isEqualTo(422);
        assertThat(accountRepository.findById("carol").orElseThrow().getPoints()).isEqualTo(70);
    }

    @Test
    void insufficientPoints_failureIsAlsoReplayed() throws Exception {
        jdbc.update("INSERT INTO loyalty_accounts (user_id, points) VALUES ('dave', 10)");
        RedemptionClient client = new RedemptionClient(port);
        String key = UUID.randomUUID().toString();

        HttpResponse<String> first = client.redeem("dave", key, 30);
        jdbc.update("UPDATE loyalty_accounts SET points = 100 WHERE user_id = 'dave'");   // bu arada puan geldi
        HttpResponse<String> retry = client.redeem("dave", key, 30);

        assertThat(first.statusCode()).isEqualTo(409);
        assertThat(retry.statusCode()).isEqualTo(409);   // aynı key = aynı yanıt, durum değişse bile
        assertThat(accountRepository.findById("dave").orElseThrow().getPoints()).isEqualTo(100);
    }
}