package com.ugustavob.client;

import org.json.JSONObject;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;

public class BrokerConnection {

    private final String host;
    private final int port;
    private final PubSubClient owner;
    private Socket socket;
    private PrintWriter out;
    private BufferedReader in;
    private Thread reader;
    private volatile boolean alive = true;
    private String clientId;

    public BrokerConnection(String host, int port, PubSubClient owner) {
        this.host = host;
        this.port = port;
        this.owner = owner;
    }

    public void start() throws IOException {
        socket = new Socket(host, port);
        out = new PrintWriter(socket.getOutputStream(), true);
        in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
        System.out.println("[PubSubClient] Conectado ao broker " + host + ":" + port);

        reader = new Thread(() -> {
            try {
                String line;
                while (alive && (line = in.readLine()) != null) {
                    owner.handleFromBroker(line);
                }
            } catch (IOException e) {
                // conexao caiu
            }
        }, "reader-" + host + ":" + port);
        reader.setDaemon(true);
        reader.start();
        System.out.println("[" + owner.getName() + "] conectado em " + host + ":" + port);
    }

    private void dispatch(String raw) {
        try {
            JSONObject obj = new JSONObject(raw);
            String action  = obj.optString("action", "");
            String topic   = obj.optString("topic", "");
            String payload = obj.optString("payload", "");
            String tag     = "[BrokerConnection][" + host + ":" + port + "]";

            switch (action) {
                case "CONNECTED":
                    clientId = payload;
                    System.out.println(tag + " ✓ Conectado ao Broker B" + port
                            + ". ID do cliente: " + clientId);
                    break;
                case "ACK_SUB":
                    System.out.println(tag + " ✓ Inscrito no tópico '" + topic + "'");
                    break;
                case "ACK_UNSUB":
                    System.out.println(tag + " Inscrição removida de '" + topic + "'");
                    owner.handleNotice("UNSUB", topic);
                    break;
                case "ACK_PUB":
                    System.out.println(tag + " ✓ Mensagem publicada no tópico '" + topic + "'");
                    break;
                case "DROPPED":
                    System.out.println(tag + " ⚠ Mensagem descartada: " + payload);
                    owner.handleNotice("DROPPED", payload);
                    break;
                case "MESSAGE":
                    owner.handleMessage(topic, payload);
                    break;
                default:
                    owner.handleNotice(action, topic + ":" + payload);
            }
        } catch (Exception e) { /* json malformado */ }
    }


    public synchronized void send(String msg) {
        if (out != null) out.println(msg);
    }

    public void close() {
        alive = false;
        try { if (socket != null) socket.close(); } catch (IOException ignored) {}
    }

    @Override
    public String toString() { return host + ":" + port; }
}