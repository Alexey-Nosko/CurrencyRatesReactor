package com.idf.currencyratesreactor.service;

import com.idf.currencyratesreactor.adapter.NbkAdapter;
import com.idf.currencyratesreactor.adapter.XeAdapter;
import com.idf.currencyratesreactor.model.CurrencyRate;
import com.idf.currencyratesreactor.repository.CurrencyRateRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.function.Tuple2;
import reactor.util.function.Tuples;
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

    @Transactional
    public Mono<BigDecimal> syncAndCompare(String code) {
        Mono<BigDecimal> nbkRateMono = nbkAdapter.fetchRate(code)
                .doOnNext(rate -> System.out.println("NBK raw: " + rate))
                .doOnError(e -> System.out.println("NBK error: " + e.getMessage()))
                .retryWhen(
                        Retry.backoff(3, Duration.ofSeconds(1))
                                .maxBackoff(Duration.ofSeconds(10))
                                .jitter(0.3)
                )
                .map(nr -> nr.value().divide(nr.nominal())) // нормализуем по номиналу
                .flatMap(rate -> {
                    CurrencyRate entity = new CurrencyRate(
                            code,
                            rate,
                            "NBK",
                            LocalDateTime.now(),
                            0
                    );
                    return repository.insertRate(entity).thenReturn(rate);
                })
                .onErrorResume(ex -> Mono.empty());

        Mono<BigDecimal> xeRateMono = xeAdapter.fetchRate(code)
                .doOnNext(rate -> System.out.println("XE raw: " + rate))
                .doOnError(e -> System.out.println("XE error: " + e.getMessage()))
                .retryWhen(
                        Retry.backoff(3, Duration.ofSeconds(1))
                                .maxBackoff(Duration.ofSeconds(10))
                                .jitter(0.3)
                )
                .flatMap(rate -> {
                    CurrencyRate entity = new CurrencyRate(
                            code,
                            rate,
                            "XE",
                            LocalDateTime.now(),
                            0
                    );
                    return repository.insertRate(entity).thenReturn(rate);
                })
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

                    // теперь, когда оба курса лежат в БД, используем уже готовый метод:
                    return currencyRateService.calculateDelta(code);
                });
    }
}
