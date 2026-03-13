package com.idf.currencyratesreactor.repository;


import com.idf.currencyratesreactor.exeption.OptimisticLockException;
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

    public Mono<Void> insertRate(CurrencyRate currencyRate) {
        return databaseClient.sql("INSERT INTO currency_rates (code, rate, source_id, updated_at, version) " +
                        "VALUES ($1, $2, $3, NOW(), $4) " +
                        "ON CONFLICT (code, source_id) DO UPDATE SET " +
                        "rate = EXCLUDED.rate, " +
                        "updated_at = NOW(), " +
                        "version = currency_rates.version + 1 " +
                        "WHERE currency_rates.version = EXCLUDED.version")
                .bind(0, currencyRate.getCode())
                .bind(1, currencyRate.getRate())
                .bind(2, currencyRate.getSourceId())
                .bind(3, currencyRate.getVersion())
                .fetch()
                .rowsUpdated()
                .flatMap(rowsUpdated -> {
                    if (rowsUpdated == 0) {
                        return Mono.error(new OptimisticLockException("Version conflict occurred"));
                    }
                    return Mono.empty();
                });
    }
}