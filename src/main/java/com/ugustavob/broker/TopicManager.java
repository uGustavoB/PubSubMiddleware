package com.ugustavob.broker;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;

public class TopicManager {

    private final ConcurrentHashMap<String, CopyOnWriteArraySet<ClientHandler>> topics
            = new ConcurrentHashMap<>();
    private final String brokerId;

    public TopicManager(String brokerId) {
        this.brokerId = brokerId;
    }

    public void subscribe(String topic, ClientHandler c) {
        CopyOnWriteArraySet<ClientHandler> set =
                topics.computeIfAbsent(topic, k -> new CopyOnWriteArraySet<>());
        set.add(c);
        System.out.println("[TopicManager] Cliente " + c.id + " inscrito no tópico '"
                + topic + "'. Total de inscritos: " + set.size());
    }

    public void unsubscribe(String topic, ClientHandler c) {
        CopyOnWriteArraySet<ClientHandler> set = topics.get(topic);
        if (set != null) {
            set.remove(c);
            if (set.isEmpty()) {
                topics.remove(topic);
                System.out.println("[TopicManager] Tópico '" + topic + "' removido (sem inscritos).");
            }
        }
    }

    public Set<ClientHandler> getSubscribers(String topic) {
        return topics.get(topic);
    }

    public void removeSubscriberFromAll(ClientHandler c) {
        for (String t : topics.keySet()) {
            unsubscribe(t, c);
        }
    }

    public int size() { return topics.size(); }
}