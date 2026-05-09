package com.ugustavob.client;

import org.json.JSONObject;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiConsumer;

public class PubSubClient {

    private final List<BrokerConnection> connections = new ArrayList<>();
    private BiConsumer<String, String> onMessage;
    private BiConsumer<String, String> onNotice;
    private final String name;

    public PubSubClient(String name) {
        this.name = name;
    }

    public void addBroker(String host, int port) throws IOException {
        BrokerConnection bc = new BrokerConnection(host, port, this);
        bc.start();
        connections.add(bc);
    }

    private BrokerConnection pick(String topic) {
        int idx = Math.abs(topic.hashCode()) % connections.size();
        return connections.get(idx);
    }

    public void subscribe(String topic) {
        pick(topic).send(build("SUBSCRIBE", topic, ""));
    }

    public void unsubscribe(String topic) {
        pick(topic).send(build("UNSUBSCRIBE", topic, ""));
    }

    public void publish(String topic, String payload) {
        pick(topic).send(build("PUBLISH", topic, payload));
    }

    public void onMessage(BiConsumer<String, String> cb) { this.onMessage = cb; }
    public void onNotice(BiConsumer<String, String> cb) { this.onNotice = cb; }

    void handleMessage(String topic, String payload) {
        if (onMessage != null) onMessage.accept(topic, payload);
    }

    void handleNotice(String action, String info) {
        if ("UNSUB".equals(action)) {
            System.out.println("[PubSubClient] Inscrição removida de '" + info + "'");
        }
        if (onNotice != null) onNotice.accept(action, info);
    }

    public void closeAll() {
        for (BrokerConnection bc : connections) bc.close();
        System.out.println("[PubSubClient] Desconectado de todos os brokers.");
    }

    void handleFromBroker(String raw) {
        try {
            JSONObject obj = new JSONObject(raw);
            String action  = obj.optString("action", "");
            String topic   = obj.optString("topic", "");
            String payload = obj.optString("payload", "");
            if ("MESSAGE".equals(action) && onMessage != null) {
                onMessage.accept(topic, payload);
            } else if (onNotice != null) {
                onNotice.accept(action, topic + ":" + payload);
            }
        } catch (Exception e) {
            // resposta malformada, ignora
        }
    }

    public void close() {
        for (BrokerConnection bc : connections) bc.close();
    }

    public String getName() { return name; }

    private static String build(String action, String topic, String payload) {
        JSONObject obj = new JSONObject();
        obj.put("action", action);
        obj.put("topic", topic);
        obj.put("payload", payload == null ? "" : payload);
        return obj.toString();
    }
}