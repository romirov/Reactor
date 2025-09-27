package com.marulab.reactor

import com.marulab.reactor.config.DatabaseConfig
import org.junit.jupiter.api.Test
import org.springframework.boot.test.context.SpringBootTest

@SpringBootTest(classes = [DatabaseConfig::class])
class ReactorApplicationTests {

	@Test
	fun contextLoads() {
	}

}
