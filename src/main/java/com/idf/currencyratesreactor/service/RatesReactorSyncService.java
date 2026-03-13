package com.idf.currencyratesreactor.service;

import com.idf.currencyratesreactor.adapter.NbkAdapter;
import com.idf.currencyratesreactor.adapter.XeAdapter;
import com.idf.currencyratesreactor.model.CurrencyRate;
import com.idf.currencyratesreactor.repository.CurrencyRateRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDateTime;

@Service
@RequiredArgsConstructor
public class RatesReactorSyncService {

    private final NbkAdapter nbkAdapter;
    private final XeAdapter xeAdapter;
    private final CurrencyRateRepository repository;
    private final CurrencyRateService currencyRateService;

    public Mono<BigDecimal> syncAndCompare(String code) {
        Mono<Integer> nbkVersionMono = repository.findByCodeAndSource(code, "NBK")
                .map(CurrencyRate::getVersion)
                .defaultIfEmpty(0);

        Mono<Integer> xeVersionMono = repository.findByCodeAndSource(code, "XE")
                .map(CurrencyRate::getVersion)
                .defaultIfEmpty(0);

        Mono<BigDecimal> nbkRateMono = nbkAdapter.fetchRate(code)
                .doOnNext(rate -> System.out.println("NBK raw: " + rate))
                .doOnError(e -> System.out.println("NBK error: " + e.getMessage()))
                .retryWhen(
                        Retry.backoff(3, Duration.ofSeconds(1))
                                .maxBackoff(Duration.ofSeconds(10))
                                .jitter(0.3)
                )
                .map(nr -> nr.value().divide(nr.nominal()))
                .flatMap(rate -> nbkVersionMono.flatMap(expectedVersion -> {
                    CurrencyRate entity = new CurrencyRate(
                            code,
                            rate,
                            "NBK",
                            LocalDateTime.now(),
                            expectedVersion
                    );
                    return repository.insertRate(entity).thenReturn(rate);
                }))
                .onErrorResume(ex -> Mono.empty());

        Mono<BigDecimal> xeRateMono = xeAdapter.fetchRate(code)
                .doOnNext(rate -> System.out.println("XE raw: " + rate))
                .doOnError(e -> System.out.println("XE error: " + e.getMessage()))
                .retryWhen(
                        Retry.backoff(3, Duration.ofSeconds(1))
                                .maxBackoff(Duration.ofSeconds(10))
                                .jitter(0.3)
                )
                .flatMap(rate -> xeVersionMono.flatMap(expectedVersion -> {
                    CurrencyRate entity = new CurrencyRate(
                            code,
                            rate,
                            "XE",
                            LocalDateTime.now(),
                            expectedVersion
                    );
                    return repository.insertRate(entity).thenReturn(rate);
                }))
                .onErrorResume(ex -> Mono.empty());

        return Flux.zip(nbkRateMono,
                        xeRateMono)
                .doOnNext(tuple -> System.out.println("ZIPPED: " + tuple))
                .next()
                .flatMap(tuple -> {
                    BigDecimal nbk = tuple.getT1();
                    BigDecimal xe  = tuple.getT2();

                    if (nbk == null || xe == null) {
                        return Mono.error(new IllegalStateException(
                                "Cannot calculate delta: one of sources is unavailable"));
                    }

                    return currencyRateService.calculateDelta(code);
                });
    }
}
