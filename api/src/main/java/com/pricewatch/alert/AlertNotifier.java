package com.pricewatch.alert;

import com.pricewatch.config.PriceWatchProperties;
import com.pricewatch.dto.AlertMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Component;

/** Delivers an alert to the user. Email via SMTP (Mailpit in docker-compose); logs when mail is disabled. */
@Component
public class AlertNotifier {

    private static final Logger log = LoggerFactory.getLogger(AlertNotifier.class);

    private final JavaMailSender mailSender;
    private final PriceWatchProperties.Alerts config;

    public AlertNotifier(JavaMailSender mailSender, PriceWatchProperties props) {
        this.mailSender = mailSender;
        this.config = props.alerts();
    }

    public void send(AlertMessage m) {
        String subject = switch (m.type()) {
            case RESTOCK -> "Back in stock: " + m.productName();
            case TARGET_REACHED -> "Target price reached: " + m.productName();
            case PRICE_DROP -> "Price drop: " + m.productName();
        };
        String body = m.message() + (m.productUrl() != null ? "\n\nView it here: " + m.productUrl() : "")
                + "\n\n— PriceWatch";

        if (!config.mailEnabled()) {
            log.info("[ALERT -> {}] {}", m.email(), m.message());
            return;
        }
        SimpleMailMessage mail = new SimpleMailMessage();
        mail.setFrom(config.mailFrom());
        mail.setTo(m.email());
        mail.setSubject(subject);
        mail.setText(body);
        mailSender.send(mail);
    }
}
