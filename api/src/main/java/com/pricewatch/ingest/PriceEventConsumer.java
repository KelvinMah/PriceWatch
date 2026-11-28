package com.pricewatch.ingest;

import com.pricewatch.dto.PriceEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.EnumMap;
import java.util.Map;

@Component
public class PriceEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(PriceEventConsumer.class);

    private final PriceEventParser parser;
    private final IngestionService ingestionService;
    private final Map<IngestResult, Counter> counters = new EnumMap<>(IngestResult.class);
    private final Timer timer;

    public PriceEventConsumer(PriceEventParser parser, IngestionService ingestionService, MeterRegistry registry) {
        this.parser = parser;
        this.ingestionService = ingestionService;
        for (IngestResult r : IngestResult.values()) {
            counters.put(r, Counter.builder("pricewatch.ingest.events")
                    .tag("result", r.name().toLowerCase())
                    .register(registry));
        }
        this.timer = Timer.builder("pricewatch.ingest.latency").register(registry);
    }

    @KafkaListener(topics = "${pricewatch.topics.price-events}", groupId = "pricewatch-ingest")
    public void onMessage(ConsumerRecord<String, String> record) {
        PriceEvent event = parser.parse(record.value());
        IngestResult result = timer.record(() -> ingestionService.ingest(event));
        counters.get(result).increment();
        if (log.isDebugEnabled()) {
            log.debug("{} {} {}:{} @ {}", result, event.eventId(), event.retailer(), event.sku(), event.price());
        }
    }
}
