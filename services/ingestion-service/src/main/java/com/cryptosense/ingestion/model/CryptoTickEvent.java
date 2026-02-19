package com.cryptosense.ingestion.model;

import lombok.Builder;

@Builder
public record CryptoTickEvent(
    String symbol,
    String price,
    String quantity,
    Long tradeTime
) {}