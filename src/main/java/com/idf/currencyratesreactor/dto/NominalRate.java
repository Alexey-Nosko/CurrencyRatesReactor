package com.idf.currencyratesreactor.dto;

import java.math.BigDecimal;

public record NominalRate(BigDecimal nominal, BigDecimal value) {
}