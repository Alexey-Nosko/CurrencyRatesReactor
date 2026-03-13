package com.idf.currencyratesreactor.service;

import com.idf.currencyratesreactor.exeption.OptimisticLockException;
import com.idf.currencyratesreactor.model.CurrencyRate;
import com.idf.currencyratesreactor.repository.CurrencyRateRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;

@Service
@RequiredArgsConstructor
public class CurrencyRateService {

    private final CurrencyRateRepository repository;

    // Метод для вычисления дельты между курсами
    @Transactional
    public Mono<BigDecimal> calculateDelta(String code) {
        Mono<CurrencyRate> nbkRate = repository.findByCodeAndSource(code, "NBK");
        Mono<CurrencyRate> xeRate = repository.findByCodeAndSource(code, "XE");

        return Mono.zip(nbkRate, xeRate, (nbk, xe) -> nbk.getRate().subtract(xe.getRate()));
    }

    // Метод для обновления курса валюты с проверкой версии
    public Mono<Void> updateCurrencyRate(String code, String sourceId, BigDecimal rate, int expectedVersion) {
        return repository.updateRate(code, sourceId, rate, expectedVersion)
                .flatMap(rowsUpdated -> {
                    if (rowsUpdated == 0) {
                        return Mono.error(new OptimisticLockException("Version conflict occurred"));
                    }
                    return Mono.empty();
                });
    }

    // Метод для добавления нового курса в базу данных
    public Mono<Void> addCurrencyRate(CurrencyRate currencyRate) {
        return repository.insertRate(currencyRate);
    }
}