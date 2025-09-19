package com.jpmc.midascore;

import com.jpmc.midascore.foundation.Incentive;
import com.jpmc.midascore.foundation.Transaction;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

@Component
public class IncentiveClient {

    private final RestTemplate restTemplate;
    private final String incentiveUrl;

    public IncentiveClient(
            RestTemplateBuilder builder,
            @Value("${incentive.base-url:http://localhost:8080}") String baseUrl
    ) {
        this.restTemplate = builder.build();
        // Endpoint is fixed at /incentive in the jar you were given
        this.incentiveUrl = baseUrl.endsWith("/") ? baseUrl + "incentive" : baseUrl + "/incentive";
    }

    public Incentive fetchIncentive(Transaction txn) {
        // Simple POST with the Transaction object; Spring handles (de)serialization
        Incentive result = restTemplate.postForObject(incentiveUrl, txn, Incentive.class);
        if (result == null) {
            // Defensive: the API *should* return a payload; treat null as 0
            return new Incentive(0.0f);
        }
        // Guarantee non-negative incentive per contract
        if (result.getAmount() < 0.0f) {
            result.setAmount(0.0f);
        }
        return result;
    }
}
