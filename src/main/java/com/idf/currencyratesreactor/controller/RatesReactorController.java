package com.idf.currencyratesreactor.controller;

import com.idf.currencyratesreactor.service.RatesReactorSyncService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;

@RestController
@RequiredArgsConstructor
public class RatesReactorController {

    private final RatesReactorSyncService ratesReactorSyncService;

    /**
     * GET /sync-and-compare?code=USD
     * 1) Параллельно бьёт NBK и XE, сохраняет курсы в БД,
     * 2) считает дельту NBK - XE в реальном времени и отдаёт её пользователю.
     */
    @GetMapping("/sync-and-compare")
    public Mono<BigDecimal> syncAndCompare(@RequestParam("code") String code) {
        return ratesReactorSyncService.syncAndCompare(code);
    }
}
