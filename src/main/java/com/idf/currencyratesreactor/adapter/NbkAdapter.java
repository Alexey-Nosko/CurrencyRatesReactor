package com.idf.currencyratesreactor.adapter;

import lombok.RequiredArgsConstructor;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.jsoup.select.Elements;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.math.BigDecimal;

@Component
public class NbkAdapter {

    private final String ratesUrl;

    public NbkAdapter(@Value("${nbk.rates-url}") String ratesUrl) {
        this.ratesUrl = ratesUrl;
    }

    /**
     * Возвращает номинал и значение курса для указанного кода валюты.
     * Предполагается, что на странице есть HTML-таблица, где одна из колонок — код валюты.
     */
    public Mono<NominalRate> fetchRate(String currencyCode) {
        return Mono.fromCallable(() -> parseRateBlocking(currencyCode))
                .subscribeOn(Schedulers.boundedElastic());
    }

    private NominalRate parseRateBlocking(String currencyCode) throws IOException {
        Document document = Jsoup.connect(ratesUrl)
                .userAgent("Mozilla/5.0 (compatible; CurrencyRatesReactor/1.0)")
                .get();

        // На странице НБК строка для USD/KZT выглядит как:
        // <td class="text-start">1 ДОЛЛАР США</td>
        // <td>USD / KZT</td>
        // <td>491.68</td>
        //
        // Ищем строку, где в одной из ячеек есть "<CODE> / KZT".
        String pair = currencyCode.toUpperCase() + " / KZT";
        Element row = document.select("tr:has(td:matchesOwn(^" + pair + "$))")
                .first();

        if (row == null) {
            throw new IllegalStateException("Currency pair not found on NBK page: " + pair);
        }

        Elements cells = row.select("td");
        if (cells.size() < 4) {
            throw new IllegalStateException("Unexpected NBK row structure for pair: " + pair);
        }

        // Номинал лежит в ячейке вида "1 ДОЛЛАР США"
        String nominalText = cells.get(1).text()
                .replace('\u00A0', ' ')
                .trim();
        BigDecimal nominal = extractLeadingNumber(nominalText);
        if (nominal == null) {
            nominal = BigDecimal.ONE;
        }

        // Курс лежит в следующей ячейке, например "491.68"
        String rateRaw = cells.get(3).text()
                .replace('\u00A0', ' ')
                .replace(" ", "")
                .replace(",", ".");
        BigDecimal value;
        try {
            value = new BigDecimal(rateRaw);
        } catch (NumberFormatException e) {
            throw new IllegalStateException("Cannot parse NBK rate value: " + rateRaw, e);
        }

        return new NominalRate(nominal, value);
    }

    private BigDecimal extractLeadingNumber(String text) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < text.length(); i++) {
            char ch = text.charAt(i);
            if (Character.isDigit(ch) || ch == ',' || ch == '.') {
                sb.append(ch);
            } else if (!sb.isEmpty()) {
                break;
            }
        }
        if (sb.isEmpty()) {
            return null;
        }
        String normalized = sb.toString().replace(",", ".");
        try {
            return new BigDecimal(normalized);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    public record NominalRate(BigDecimal nominal, BigDecimal value) {
    }
}

