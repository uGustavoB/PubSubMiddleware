package com.ugustavob.broker;

import org.json.JSONObject;
import java.util.HashMap;
import java.util.Map;

public class Protocol {

    public static String build(String action, String topic, String payload) {
        JSONObject obj = new JSONObject();
        obj.put("action", action);
        obj.put("topic", topic);
        obj.put("payload", payload == null ? "" : payload);
        return obj.toString();
    }

    public static Map<String, String> parse(String raw) {
        Map<String, String> map = new HashMap<>();
        try {
            JSONObject obj = new JSONObject(raw);
            for (String key : obj.keySet()) {
                map.put(key, obj.optString(key, ""));
            }
        } catch (Exception e) {
            // json malformado, devolve mapa vazio
        }
        return map;
    }
}