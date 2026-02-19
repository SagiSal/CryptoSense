package com.cryptosense.ingestion.client;

import com.cryptosense.ingestion.model.CryptoTickEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.util.concurrent.CompletionStage;

@Slf4j
@Component
@RequiredArgsConstructor
public class BinanceWebSocketClient implements WebSocket.Listener {

    private final KafkaTemplate<String, CryptoTickEvent> kafkaTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final StringBuilder messageBuffer = new StringBuilder();

    @PostConstruct
    public void connect() {
        HttpClient.newHttpClient()
                .newWebSocketBuilder()
                .buildAsync(URI.create(
                    "wss://stream.binance.com:9443/stream?streams=" +
                    "btcusdt@aggTrade/ethusdt@aggTrade/solusdt@aggTrade"
                ), this)
                .thenAccept(ws -> log.info("✅ Connected to Binance WebSocket"))
                .exceptionally(ex -> {
                    log.error("❌ Failed to connect: {}", ex.getMessage());
                    scheduleReconnect();
                    return null;
                });
    }

    @Override
    public CompletionStage<?> onText(WebSocket ws, CharSequence data, boolean last) {
        messageBuffer.append(data);
        if (last) {
            handleMessage(messageBuffer.toString());
            messageBuffer.setLength(0);
        }
        ws.request(1);
        return null;
    }

    private void handleMessage(String raw) {
        try {
            JsonNode root = objectMapper.readTree(raw);
            JsonNode data = root.path("data");

            CryptoTickEvent event = CryptoTickEvent.builder()
                    .symbol(data.path("s").asText())
                    .price(data.path("p").asText())
                    .quantity(data.path("q").asText())
                    .tradeTime(data.path("T").asLong())
                    .build();

            kafkaTemplate.send("crypto.raw", event.symbol(), event);
            log.debug("📨 Published: {} @ {}", event.symbol(), event.price());

        } catch (Exception e) {
            log.error("Failed to parse message: {}", e.getMessage());
        }
    }

    @Override
    public void onError(WebSocket ws, Throwable error) {
        log.error("WebSocket error: {}", error.getMessage());
        scheduleReconnect();
    }

    @Override
    public CompletionStage<?> onClose(WebSocket ws, int statusCode, String reason) {
        log.warn("WebSocket closed: {} — reconnecting...", reason);
        scheduleReconnect();
        return null;
    }

    private void scheduleReconnect() {
        Thread.ofVirtual().start(() -> {
            try {
                Thread.sleep(5000);
                connect();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
    }
}