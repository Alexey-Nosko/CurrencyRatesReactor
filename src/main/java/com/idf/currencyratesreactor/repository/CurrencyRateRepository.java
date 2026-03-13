package com.idf.currencyratesreactor.repository;


import com.idf.currencyratesreactor.model.CurrencyRate;
import lombok.RequiredArgsConstructor;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Repository
@RequiredArgsConstructor
public class CurrencyRateRepository {

    private final DatabaseClient databaseClient;

    // Метод для получения курса по валюте и источнику
    public Mono<CurrencyRate> findByCodeAndSource(String code, String sourceId) {
        return databaseClient.sql("SELECT code, rate, source_id, updated_at, version " +
                        "FROM currency_rates WHERE code = $1 AND source_id = $2")
                .bind(0, code)
                .bind(1, sourceId)
                .map((row, metadata) -> new CurrencyRate(
                        row.get("code", String.class),
                        row.get("rate", BigDecimal.class),
                        row.get("source_id", String.class),
                        row.get("updated_at", LocalDateTime.class),
                        row.get("version", Integer.class)
                ))
                .one();
    }

    // Метод для обновления курса с оптимистичным блокированием
    public Mono<Long> updateRate(String code, String sourceId, BigDecimal rate, int expectedVersion) {
        return databaseClient.sql("UPDATE currency_rates " +
                        "SET rate = $1, updated_at = NOW(), version = version + 1 " +
                        "WHERE code = $2 AND source_id = $3 AND version = $4")
                .bind(0, rate)
                .bind(1, code)
                .bind(2, sourceId)
                .bind(3, expectedVersion)
                .fetch()
                .rowsUpdated(); // Возвращает количество обновленных строк
    }

    // Метод для вставки новой записи
    public Mono<Void> insertRate(CurrencyRate currencyRate) {
        return databaseClient.sql("INSERT INTO currency_rates (code, rate, source_id, updated_at, version) " +
                        "VALUES ($1, $2, $3, NOW(), $4)")
                .bind(0, currencyRate.getCode())
                .bind(1, currencyRate.getRate())
                .bind(2, currencyRate.getSourceId())
                .bind(3, currencyRate.getVersion())
                .fetch()
                .rowsUpdated()
                .then(); // Возвращает Mono<Void> после выполнения INSERT
    }
}