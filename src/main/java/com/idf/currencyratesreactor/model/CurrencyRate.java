package com.idf.currencyratesreactor.model;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Getter
@Setter
@AllArgsConstructor
@NoArgsConstructor
@Table("currency_rates")
public class CurrencyRate {

    @Id
    private String code;
    private BigDecimal rate;
    private String sourceId;
    private LocalDateTime updatedAt;
    private int version;
}
