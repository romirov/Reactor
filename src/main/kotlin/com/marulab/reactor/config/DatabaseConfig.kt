package com.marulab.reactor.config

import io.r2dbc.postgresql.PostgresqlConnectionConfiguration
import io.r2dbc.postgresql.PostgresqlConnectionFactory
import io.r2dbc.spi.ConnectionFactory
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.r2dbc.connection.R2dbcTransactionManager
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.transaction.ReactiveTransactionManager


@Configuration
class DatabaseConfig {

    @Bean
    fun connectionFactory(): ConnectionFactory {
        val configuration: PostgresqlConnectionConfiguration = PostgresqlConnectionConfiguration.builder()
            .host("localhost")
            .port(5432)
            .username("user")
            .password("password")
            .database("mydatabase")
            .build()

        return PostgresqlConnectionFactory(configuration)
    }

    @Bean
    fun databaseClient(connectionFactory: ConnectionFactory): DatabaseClient {
        return DatabaseClient.create(connectionFactory)
    }

    @Bean
    fun transactionManager(connectionFactory: ConnectionFactory): ReactiveTransactionManager {
        return R2dbcTransactionManager(connectionFactory)
    }
}