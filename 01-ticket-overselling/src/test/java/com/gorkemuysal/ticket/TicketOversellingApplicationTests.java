package com.gorkemuysal.ticket;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = {
		"logging.level.org.hibernate.SQL=info",
		"logging.level.org.hibernate.orm.jdbc.error=error"
})
class TicketOversellingApplicationTests {

	@Test
	void contextLoads() {
	}

}
