package com.idf.currencyratesreactor.adapter;

import lombok.RequiredArgsConstructor;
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

    private final String converterUrlTemplate;

    // Пример регэкспа для поиска значения из JSON в <script>-теге
    private static final Pattern RATE_PATTERN = Pattern.compile("\"midMarketRate\"\\s*:\\s*([0-9.]+)");

    public XeAdapter(
            @Value("${xe.converter-url-template}")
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

        // 1) Попробуем найти данные в JSON внутри <script> (если структура страницы это позволяет).
        BigDecimal fromScript = extractFromScriptJson(document);
        if (fromScript != null) {
            return fromScript;
        }

        // 2) Основной путь: берём значение из DOM.
        BigDecimal fromDom = extractFromDom(document, currencyCode);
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

    private BigDecimal extractFromDom(Document document, String currencyCode) {
        // На странице XE для пары USD/KZT выводится строка вида:
        // <p class="mx-2 text-lg font-semibold text-xe-neutral-1000 md:text-2xl">
        //     1 USD = 490.977 KZT
        // </p>
        //
        // Ищем такие абзацы и вытаскиваем число после знака "=".
        Elements rateElements = document.select("p:matchesOwn(" + currencyCode.toUpperCase() + " = .* KZT)");
        for (Element el : rateElements) {
            String text = el.text(); // "1 USD = 490.977 KZT"

            String[] parts = text.split("=");
            if (parts.length < 2) {
                continue;
            }
            String right = parts[1].trim(); // "490.977 KZT"
            int spaceIdx = right.indexOf(' ');
            if (spaceIdx > 0) {
                right = right.substring(0, spaceIdx); // "490.977"
            }

            String normalized = right
                    .replace('\u00A0', ' ')
                    .replace(",", "");
            try {
                return new BigDecimal(normalized);
            } catch (NumberFormatException ignored) {
                // пробуем следующий элемент
            }
        }
        return null;
    }
}

