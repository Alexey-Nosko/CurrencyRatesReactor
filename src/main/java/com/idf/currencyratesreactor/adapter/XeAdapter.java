package com.idf.currencyratesreactor.adapter;

import org.jsoup.Jsoup;
import org.jsoup.nodes.DataNode;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.jsoup.select.Elements;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

@Component
public class XeAdapter {

    /**
     * Пример: https://www.xe.com/currencyconverter/convert/?Amount=1&From=USD&To=KZT
     * Шаблон URL можно задать через application.properties:
     * xe.converter-url-template=https://www.xe.com/currencyconverter/convert/?Amount=1&From=%s&To=KZT
     */
    private final String converterUrlTemplate;

    // Пример регэкспа для поиска значения из JSON в <script>-теге
    private static final Pattern RATE_PATTERN = Pattern.compile("\"midMarketRate\"\\s*:\\s*([0-9.]+)");

    public XeAdapter(
            @Value("${xe.converter-url-template:https://www.xe.com/currencyconverter/convert/?Amount=1&From=%s&To=KZT}")
            String converterUrlTemplate
    ) {
        this.converterUrlTemplate = converterUrlTemplate;
    }

    /**
     * Возвращает курс для указанного кода валюты относительно базовой (по шаблону URL).
     */
    public Mono<BigDecimal> fetchRate(String currencyCode) {
        return Mono.fromCallable(() -> parseRateBlocking(currencyCode))
                .subscribeOn(Schedulers.boundedElastic());
    }

    private BigDecimal parseRateBlocking(String currencyCode) throws IOException {
        String url = converterUrlTemplate.formatted(currencyCode.toUpperCase());
        Document document = Jsoup.connect(url)
                .userAgent("Mozilla/5.0 (compatible; CurrencyRatesReactor/1.0)")
                .get();

        // 1) Попробуем найти данные в JSON внутри <script>
        BigDecimal fromScript = extractFromScriptJson(document);
        if (fromScript != null) {
            return fromScript;
        }

        // 2) Если не получилось, пробуем взять значение из DOM (динамический контент,
        //    но иногда сайт отдает его уже "пререндеренным").
        BigDecimal fromDom = extractFromDom(document);
        if (fromDom != null) {
            return fromDom;
        }

        throw new IllegalStateException("Unable to parse rate for currency " + currencyCode + " from XE");
    }

    private BigDecimal extractFromScriptJson(Document document) {
        Elements scriptElements = document.select("script[type=\"application/json\"], script");
        for (Element script : scriptElements) {
            for (DataNode dataNode : script.dataNodes()) {
                String data = dataNode.getWholeData();
                Matcher matcher = RATE_PATTERN.matcher(data);
                if (matcher.find()) {
                    String raw = matcher.group(1);
                    try {
                        return new BigDecimal(raw);
                    } catch (NumberFormatException ignored) {
                        // пробуем следующий
                    }
                }
            }

            String data = script.data();
            Matcher matcher = RATE_PATTERN.matcher(data);
            if (matcher.find()) {
                String raw = matcher.group(1);
                try {
                    return new BigDecimal(raw);
                } catch (NumberFormatException ignored) {
                    // пробуем следующий
                }
            }
        }
        return null;
    }

    private BigDecimal extractFromDom(Document document) {
        // Пример CSS-селектора: на XE есть элемент вроде
        // <p class="result__BigRate-sc-1bsijpp-1 ...">448.1234 KZT</p>
        Elements rateElements = document.select("p[class*=\"result__BigRate\"], span[class*=\"result__BigRate\"]");
        for (Element el : rateElements) {
            String text = el.text();
            // Оставляем только число (до первого пробела или валютного кода)
            String normalized = text.replace('\u00A0', ' ').trim();
            int spaceIdx = normalized.indexOf(' ');
            if (spaceIdx > 0) {
                normalized = normalized.substring(0, spaceIdx);
            }
            normalized = normalized.replace(",", "");
            try {
                return new BigDecimal(normalized);
            } catch (NumberFormatException ignored) {
                // пробуем следующий элемент
            }
        }
        return null;
    }
}

