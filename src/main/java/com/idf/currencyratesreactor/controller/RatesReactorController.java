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

    @GetMapping("/sync-and-compare")
    public Mono<BigDecimal> syncAndCompare(@RequestParam("code") String code) {
        return ratesReactorSyncService.syncAndCompare(code);
    }
}
