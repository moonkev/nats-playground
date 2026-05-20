package io.github.moonkev.nats.playground.pullconsumer;

import io.nats.client.Connection;
import io.nats.client.JetStream;
import io.nats.client.JetStreamApiException;
import io.nats.client.JetStreamManagement;
import io.nats.client.JetStreamSubscription;
import io.nats.client.Message;
import io.nats.client.Nats;
import io.nats.client.PullSubscribeOptions;
import io.nats.client.Subscription;
import io.nats.client.api.StorageType;
import io.nats.client.api.StreamConfiguration;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

public final class PullConsumerApp {
    private static final String DEFAULT_URL = "nats://127.0.0.1:4222";
    private static final String DEFAULT_STREAM = "PULL_DEMO";
    private static final String DEFAULT_SUBJECT = "demo.pull.requests";
    private static final String DEFAULT_DURABLE = "pull-workers";
    private static final int DEFAULT_BATCH = 1;

    private PullConsumerApp() {
    }

    public static void main(String[] args) {
        try {
            run(args);
        } catch (Exception e) {
            System.err.println(e.getMessage());
            if (Boolean.getBoolean("pullconsumer.java.debug")) {
                e.printStackTrace(System.err);
            }
            System.exit(1);
        }
    }

    private static void run(String[] args) throws Exception {
        if (args.length == 0 || isHelp(args[0])) {
            usage();
            return;
        }

        String command = args[0];
        Map<String, String> flags = parseFlags(args, 1);
        switch (command) {
            case "publish" -> publish(flags);
            case "pull" -> pull(flags);
            default -> throw new IllegalArgumentException("unknown command: " + command);
        }
    }

    private static void publish(Map<String, String> flags) throws Exception {
        String url = getString(flags, "url", envOrDefault("NATS_URL", DEFAULT_URL));
        String stream = getString(flags, "stream", DEFAULT_STREAM);
        String subject = getString(flags, "subject", DEFAULT_SUBJECT);
        String message = getString(flags, "message", "pull request");
        int count = getInt(flags, "count", 10);
            long timeout = parseDurationMs(getString(flags, "timeout", "5s"));
            boolean quiet = flags.containsKey("quiet");

        if (count <= 0) {
            throw new IllegalArgumentException("count must be greater than zero");
        }

        try (Connection connection = Nats.connect(url)) {
            JetStreamManagement jsm = connection.jetStreamManagement();
            ensureStream(jsm, stream, subject);

            JetStream js = connection.jetStream();
            // Create a simple inbox by generating a unique string
            String inboxId = java.util.UUID.randomUUID().toString();
            String replyInbox = "_INBOX." + inboxId;
            Subscription replySub = connection.subscribe(replyInbox);

            int successful = 0;
            for (int index = 0; index < count; index++) {
                String payload = message + "-" + index + ":" + replyInbox;
                try {
                    js.publish(subject, payload.getBytes(StandardCharsets.UTF_8));
                } catch (Exception e) {
                    System.err.println("publish failed: " + e.getMessage());
                    continue;
                }

                try {
                    Message response = replySub.nextMessage(Duration.ofMillis(timeout));
                    if (response != null) {
                        successful++;
                            if (!quiet) {
                                System.out.println("[java] response " + index + ": " + new String(response.getData(), StandardCharsets.UTF_8));
                            }
                    }
                } catch (Exception e) {
                        if (!quiet) {
                            System.err.println("request " + index + ": no response (" + e.getMessage() + ")");
                        }
                }
            }

            System.out.println("sent " + count + " requests, received " + successful + " responses");
        }
    }

    private static void pull(Map<String, String> flags) throws Exception {
        String url = getString(flags, "url", envOrDefault("NATS_URL", DEFAULT_URL));
        String stream = getString(flags, "stream", DEFAULT_STREAM);
        String subject = getString(flags, "subject", DEFAULT_SUBJECT);
        String durable = getString(flags, "durable", DEFAULT_DURABLE);
        int batch = getInt(flags, "batch", DEFAULT_BATCH);
        Duration wait = parseDuration(getString(flags, "wait", "5s"));

        if (batch <= 0) {
            throw new IllegalArgumentException("batch must be greater than zero");
        }

        try (Connection connection = Nats.connect(url)) {
            JetStreamManagement jsm = connection.jetStreamManagement();
            ensureStream(jsm, stream, subject);

            JetStream js = connection.jetStream();
            JetStreamSubscription subscription = js.subscribe(
                    subject,
                    PullSubscribeOptions.builder()
                            .durable(durable)
                            .build());

            System.out.println("pulling requests from stream " + stream + " subject " + subject + " durable " + durable);
            while (true) {
                List<Message> messages = subscription.fetch(batch, wait);
                if (messages.isEmpty()) {
                    continue;
                }

                for (Message message : messages) {
                    String payload = new String(message.getData(), StandardCharsets.UTF_8).trim();
                    String[] parts = payload.split(":", 2);
                    String request = parts[0];
                    String replyTo = parts.length > 1 ? parts[1] : null;
                    System.out.println("[java] processing request: " + request + " (reply=" + replyTo + ")");

                    // Send response back to the requester's reply inbox
                    if (replyTo != null && !replyTo.isEmpty()) {
                        String response = "response to: " + request;
                        try {
                            connection.publish(replyTo, response.getBytes(StandardCharsets.UTF_8));
                        } catch (Exception e) {
                            System.err.println("failed to publish response: " + e.getMessage());
                        }
                    }

                    message.ack();
                }
            }
        }
    }

    private static void ensureStream(JetStreamManagement jsm, String stream, String subject) throws IOException, JetStreamApiException {
        try {
            jsm.getStreamInfo(stream);
            return;
        } catch (IOException | JetStreamApiException ignore) {
        }

        jsm.addStream(StreamConfiguration.builder()
                .name(stream)
                .storageType(StorageType.Memory)
                .subjects(subject)
                .build());
    }

    private static Map<String, String> parseFlags(String[] args, int startIndex) {
        Map<String, String> flags = new LinkedHashMap<>();
        List<String> remaining = new ArrayList<>();
        for (int index = startIndex; index < args.length; index++) {
            remaining.add(args[index]);
        }

        for (int index = 0; index < remaining.size(); index++) {
            String token = remaining.get(index);
            if (!token.startsWith("-")) {
                throw new IllegalArgumentException("expected a flag but found: " + token);
            }

            String key = token.replaceFirst("^-+", "").toLowerCase(Locale.ROOT);
            if (index + 1 >= remaining.size()) {
                throw new IllegalArgumentException("missing value for flag: " + token);
            }

            String value = remaining.get(++index);
            if (value.startsWith("-") && !isNumeric(value)) {
                throw new IllegalArgumentException("missing value for flag: " + token);
            }

            flags.put(key, value);
        }

        return flags;
    }

    private static boolean isHelp(String command) {
        return "help".equalsIgnoreCase(command)
                || "-h".equals(command)
                || "--help".equals(command);
    }

    private static String getString(Map<String, String> flags, String name, String fallback) {
        String value = flags.get(name);
        return value == null || value.isBlank() ? fallback : value;
    }

    private static int getInt(Map<String, String> flags, String name, int fallback) {
        String raw = flags.get(name);
        if (raw == null || raw.isBlank()) {
            return fallback;
        }
        return Integer.parseInt(raw);
    }

    private static Duration parseDuration(String raw) {
        String value = raw.trim().toLowerCase(Locale.ROOT);
        if (value.endsWith("ms")) {
            return Duration.ofMillis(Long.parseLong(value.substring(0, value.length() - 2)));
        }
        if (value.endsWith("s")) {
            return Duration.ofSeconds(Long.parseLong(value.substring(0, value.length() - 1)));
        }
        if (value.endsWith("m")) {
            return Duration.ofMinutes(Long.parseLong(value.substring(0, value.length() - 1)));
        }
        return Duration.ofMillis(Long.parseLong(value));
    }

    private static long parseDurationMs(String raw) {
        return parseDuration(raw).toMillis();
    }

    private static boolean isNumeric(String value) {
        try {
            Long.parseLong(value);
            return true;
        } catch (NumberFormatException ignore) {
            return false;
        }
    }

    private static String envOrDefault(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value.trim();
    }

    private static void usage() {
        System.out.println("""
                Usage: pullconsumer-java <publish|pull> [flags]

                Shared flags:
                  -url       NATS server URL, defaults to NATS_URL or nats://127.0.0.1:4222
                  -stream    JetStream stream name, defaults to PULL_DEMO
                  -subject   JetStream subject, defaults to demo.pull.requests

                publish flags:
                  -message   message prefix used to build request payloads, defaults to pull request
                  -count     number of requests to publish, defaults to 10
                  -timeout   maximum time to wait for each response, examples: 500ms, 5s, 1m

                pull flags:
                  -durable   durable consumer name, defaults to pull-workers
                  -batch     number of messages to fetch per request, defaults to 25
                  -wait      maximum time to wait for each fetch, examples: 500ms, 2s, 1m
                """);
    }
}