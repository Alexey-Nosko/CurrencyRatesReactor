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


}