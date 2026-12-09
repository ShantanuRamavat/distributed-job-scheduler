package com.jobscheduler.worker.handler;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.jobscheduler.core.Json;
import com.jobscheduler.worker.runtime.JobContext;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/**
 * Scores one shard of an evaluation dataset by sending each prompt to an LLM gateway (the
 * "Project A" gateway, or anything that speaks the OpenAI-compatible chat completions API) and
 * comparing the answer with the expected one.
 * <pre>
 * {
 *   "dataset": "arith-v1", "shard": 3, "model": "default",
 *   "match": "exact" | "contains",
 *   "examples": [ { "prompt": "2+2=?", "expected": "4" }, ... ]
 * }
 * </pre>
 * Set ML_GATEWAY_URL (and ML_GATEWAY_API_KEY if needed). Gateway 5xx and network errors are
 * retried with backoff; 4xx responses and bad payloads go to the dead-letter queue.
 */
@Component
public class MlEvalHandler implements JobHandler {

    private final String gatewayUrl;
    private final String apiKey;
    private final String defaultModel;
    private final HttpClient http;

    public MlEvalHandler(@Value("${ml-eval.gateway-url:}") String gatewayUrl,
                         @Value("${ml-eval.api-key:}") String apiKey,
                         @Value("${ml-eval.model:default}") String defaultModel) {
        this.gatewayUrl = gatewayUrl.endsWith("/") ? gatewayUrl.substring(0, gatewayUrl.length() - 1) : gatewayUrl;
        this.apiKey = apiKey;
        this.defaultModel = defaultModel;
        this.http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    }

    @Override
    public String type() {
        return "ml-eval";
    }

    @Override
    public JsonNode handle(JobContext ctx) throws Exception {
        if (gatewayUrl.isBlank()) {
            throw new NonRetryableJobException("ML gateway not configured: set ML_GATEWAY_URL on the workers");
        }
        JsonNode p = ctx.payload();
        JsonNode examples = p.path("examples");
        if (!examples.isArray() || examples.isEmpty()) {
            throw new NonRetryableJobException("payload.examples must be a non-empty array");
        }
        String model = p.path("model").asText(defaultModel);
        boolean contains = "contains".equals(p.path("match").asText("exact"));

        int correct = 0;
        List<Long> latencies = new ArrayList<>();
        ArrayNode misses = Json.MAPPER.createArrayNode();
        for (int i = 0; i < examples.size(); i++) {
            ctx.checkCancelled();
            JsonNode ex = examples.get(i);
            String expected = ex.path("expected").asText();
            long t0 = System.nanoTime();
            String answer = complete(model, ex.path("prompt").asText());
            latencies.add((System.nanoTime() - t0) / 1_000_000);
            if (matches(answer, expected, contains)) {
                correct++;
            } else if (misses.size() < 20) {
                misses.add(Json.MAPPER.createObjectNode().put("index", i).put("expected", expected).put("got", answer));
            }
        }
        Collections.sort(latencies);
        ObjectNode out = Json.MAPPER.createObjectNode();
        out.put("dataset", p.path("dataset").asText("unnamed"));
        out.put("shard", p.path("shard").asInt(0));
        out.put("model", model);
        out.put("total", examples.size());
        out.put("correct", correct);
        out.put("accuracy", (double) correct / examples.size());
        out.put("latencyP50Ms", latencies.get(latencies.size() / 2));
        out.put("latencyMaxMs", latencies.get(latencies.size() - 1));
        out.set("misses", misses);
        ctx.recordSideEffect("eval-score", Json.MAPPER.createObjectNode()
                .put("dataset", out.get("dataset").asText()).put("shard", out.get("shard").asInt())
                .put("accuracy", out.get("accuracy").asDouble()));
        return out;
    }

    static boolean matches(String answer, String expected, boolean contains) {
        String a = normalize(answer);
        String e = normalize(expected);
        return contains ? a.contains(e) : a.equals(e);
    }

    static String normalize(String s) {
        return s == null ? "" : s.trim().toLowerCase(Locale.ROOT).replaceAll("[\\s.]+$", "").replaceAll("\\s+", " ");
    }

    private String complete(String model, String prompt) throws IOException, InterruptedException {
        ObjectNode body = Json.MAPPER.createObjectNode();
        body.put("model", model);
        body.put("temperature", 0);
        body.putArray("messages").addObject().put("role", "user").put("content", prompt);
        HttpRequest.Builder req = HttpRequest.newBuilder(URI.create(gatewayUrl + "/v1/chat/completions"))
                .timeout(Duration.ofSeconds(60))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(Json.write(body)));
        if (!apiKey.isBlank()) {
            req.header("Authorization", "Bearer " + apiKey);
        }
        HttpResponse<String> resp = http.send(req.build(), HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() >= 500 || resp.statusCode() == 429) {
            throw new IOException("gateway returned " + resp.statusCode());
        }
        if (resp.statusCode() >= 400) {
            throw new NonRetryableJobException("gateway rejected request: " + resp.statusCode() + " " + resp.body());
        }
        return Json.read(resp.body()).path("choices").path(0).path("message").path("content").asText();
    }
}
