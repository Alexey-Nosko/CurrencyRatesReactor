package com.idf.currencyratesreactor.adapter;

import com.idf.currencyratesreactor.dto.NominalRate;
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

    public Mono<NominalRate> fetchRate(String currencyCode) {
        return Mono.fromCallable(() -> parseRateBlocking(currencyCode))
                .subscribeOn(Schedulers.boundedElastic());
    }

    private NominalRate parseRateBlocking(String currencyCode) throws IOException {
        Document document = Jsoup.connect(ratesUrl)
                .userAgent("Mozilla/5.0 (compatible; CurrencyRatesReactor/1.0)")
                .get();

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

        String nominalText = cells.get(1).text()
                .replace('\u00A0', ' ')
                .trim();
        BigDecimal nominal = extractLeadingNumber(nominalText);
        if (nominal == null) {
            nominal = BigDecimal.ONE;
        }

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

}
