package com.idf.currencyratesreactor.service;

import com.idf.currencyratesreactor.adapter.NbkAdapter;
import com.idf.currencyratesreactor.adapter.XeAdapter;
import com.idf.currencyratesreactor.model.CurrencyRate;
import com.idf.currencyratesreactor.repository.CurrencyRateRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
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

    /**
     * 1) Параллельно бьём NBK и XE (Flux.zip),
     * 2) сохраняем оба курса в БД,
     * 3) возвращаем дельту NBK - XE в реальном времени.
     */
    public Mono<BigDecimal> fetchSaveAndDelta(String code) {
        // NBK: fetch -> normalize по номиналу -> сохранить -> вернуть курс
        Mono<BigDecimal> nbkRateMono = nbkAdapter.fetchRate(code)
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1))
                        .maxBackoff(Duration.ofSeconds(10))
                        .jitter(0.3))
                .map(nr -> nr.value().divide(nr.nominal())) // нормализация по номиналу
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
                // Если NBK совсем умер — не блокируем XE, просто не будет курса NBK
                .onErrorResume(ex -> Mono.empty());

        // XE: fetch -> сохранить -> вернуть курс
        Mono<BigDecimal> xeRateMono = xeAdapter.fetchRate(code)
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1))
                        .maxBackoff(Duration.ofSeconds(10))
                        .jitter(0.3))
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

        // Flux.zip — запускаем оба источника параллельно и объединяем результат
        return Flux.zip(
                        nbkRateMono.defaultIfEmpty(null),
                        xeRateMono.defaultIfEmpty(null),
                        (nbk, xe) -> Tuples.of(nbk, xe)
                )
                .next() // получаем единственный Tuple2<NBK, XE>
                .flatMap(tuple -> calculateDeltaSafe(tuple, code));
    }

    private Mono<BigDecimal> calculateDeltaSafe(Tuple2<BigDecimal, BigDecimal> tuple, String code) {
        BigDecimal nbk = tuple.getT1();
        BigDecimal xe  = tuple.getT2();

        if (nbk == null || xe == null) {
            // Один из сайтов упал: дельту честно посчитать нельзя
            // Можно вернуть empty, null или бросить своё исключение — на усмотрение ТЗ
            return Mono.error(new IllegalStateException(
                    "Cannot calculate delta for " + code + ": one of sources is unavailable"));
        }

        return Mono.just(nbk.subtract(xe));
    }
}
