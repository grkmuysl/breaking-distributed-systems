package com.gorkemuysal.food.order;

import com.gorkemuysal.food.messaging.OutboxEvent;
import com.gorkemuysal.food.messaging.OutboxEventRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class OutboxTest {

    @Autowired OrderService orderService;
    @Autowired OutboxEventRepository outbox;

    @Test
    void placingOrder_writesAuthorizeCommandToOutbox() {
        Order order = orderService.place("alice", "pizza-place", TestOrders.oneLine(25050));

        List<OutboxEvent> events = outbox.findByAggregateId(order.getId());

        assertThat(events).hasSize(1);
        OutboxEvent event = events.getFirst();
        assertThat(event.getTopic()).isEqualTo("payment.commands");
        assertThat(event.getType()).isEqualTo("AuthorizePayment");
        assertThat(event.getPayload()).contains(order.getId().toString(), "25050");
    }
}