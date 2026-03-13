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

    public Mono<BigDecimal> calculateDelta(String code) {
        Mono<CurrencyRate> nbkRate = repository.findByCodeAndSource(code, "NBK");
        Mono<CurrencyRate> xeRate = repository.findByCodeAndSource(code, "XE");

        return Mono.zip(nbkRate, xeRate, (nbk, xe) -> nbk.getRate().subtract(xe.getRate()));
    }

}