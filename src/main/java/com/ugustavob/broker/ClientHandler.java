package com.ugustavob.broker;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.util.Map;

public class ClientHandler implements Runnable {

    private final Socket socket;
    private final int clientNum;
    private final TopicManager topics;
    private final MessageDispatcher dispatcher;
    private final String brokerId;
    private PrintWriter out;
    final String id;

    public ClientHandler(Socket socket, int clientNum, TopicManager topics,
                         MessageDispatcher dispatcher, String brokerId) {
        this.socket = socket;
        this.clientNum = clientNum;
        this.topics = topics;
        this.dispatcher = dispatcher;
        this.brokerId = brokerId;
        this.id = String.valueOf(clientNum);
    }

    @Override
    public void run() {
        // manda o ID pro cliente logo ao conectar
        try (BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()))) {
            out = new PrintWriter(socket.getOutputStream(), true);
            send(Protocol.build("CONNECTED", "", String.valueOf(clientNum)));

            String line;
            while ((line = in.readLine()) != null) {
                handle(line);
            }
        } catch (IOException e) {
            // cliente caiu
        } finally {
            topics.removeSubscriberFromAll(this);
            System.out.println("[Broker-" + brokerId + "] Cliente #" + clientNum + " desconectado.");
            try { socket.close(); } catch (IOException ignored) {}
        }
    }

    private void handle(String raw) {
        Map<String, String> msg = Protocol.parse(raw);
        String action = msg.get("action");
        String topic  = msg.get("topic");
        if (action == null || topic == null) return;

        switch (action) {
            case "SUBSCRIBE":
                topics.subscribe(topic, this);
                send(Protocol.build("ACK_SUB", topic, "subscribed"));
                break;
            case "UNSUBSCRIBE":
                topics.unsubscribe(topic, this);
                send(Protocol.build("ACK_UNSUB", topic, "unsubscribed"));
                break;
            case "PUBLISH":
                String payload = msg.getOrDefault("payload", "");
                dispatcher.enqueue(topic, payload, topics, this);
                send(Protocol.build("ACK_PUB", topic, "published"));
                break;
            default:
                send(Protocol.build("ERROR", topic, "acao desconhecida"));
        }
    }

    public synchronized void send(String msg) {
        if (out != null) out.println(msg);
    }
}