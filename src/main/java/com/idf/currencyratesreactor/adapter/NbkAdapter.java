package com.idf.currencyratesreactor.adapter;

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

    /**
     * Пример: https://nationalbank.kz/en/exchange-rates
     * URL можно переопределить через application.properties:
     * nbk.rates-url=https://nationalbank.kz/en/exchange-rates
     */
    private final String ratesUrl;

    public NbkAdapter(@Value("${nbk.rates-url:https://nationalbank.kz/en/exchange-rates}") String ratesUrl) {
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
        Document document = Jsoup.connect(ratesUrl).get();

        // Ищем первую таблицу с данными курсов
        Elements tables = document.select("table");
        for (Element table : tables) {
            Elements rows = table.select("tbody tr");
            if (rows.isEmpty()) {
                rows = table.select("tr");
            }

            for (Element row : rows) {
                Elements cells = row.select("td");
                if (cells.size() < 3) {
                    continue;
                }

                // Примерная структура: [Наименование] [Код] [Номинал] [Курс]
                String codeText = cells.text().toUpperCase();
                if (!codeText.contains(currencyCode.toUpperCase())) {
                    continue;
                }

                // Пытаемся найти ячейки по индексам; при необходимости индексы можно скорректировать
                BigDecimal nominal = extractDecimal(cells, 2);
                BigDecimal value = extractDecimal(cells, 3);

                if (nominal != null && value != null) {
                    return new NominalRate(nominal, value);
                }
            }
        }

        throw new IllegalStateException("Currency code not found on NBK page: " + currencyCode);
    }

    private BigDecimal extractDecimal(Elements cells, int index) {
        if (index >= cells.size()) {
            return null;
        }
        String raw = cells.get(index).text()
                .replace('\u00A0', ' ')
                .replace(" ", "")
                .replace(",", "."); // на сайтах ЦБ часто используется запятая как разделитель
        try {
            return new BigDecimal(raw);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    public record NominalRate(BigDecimal nominal, BigDecimal value) {
    }
}

