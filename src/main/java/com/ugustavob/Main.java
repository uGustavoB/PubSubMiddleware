package com.ugustavob;

import com.ugustavob.broker.Broker;
import com.ugustavob.client.PubSubClient;
import org.json.JSONObject;

import java.util.Random;

public class Main {

    static final String[] PRODUTOS = {"Cadeira Gamer", "Mesa Standing", "Webcam 4K", "SSD NVMe", "Placa de Video"};
    static final String[] STATUS   = {"CONFIRMADO", "EM_SEPARACAO", "PENDENTE"};
    static final Random RNG = new Random();

    public static void main(String[] args) throws Exception {
        Broker b1 = new Broker(9001);
        Broker b2 = new Broker(9002);
        new Thread(b1::start, "broker-9001").start();
        new Thread(b2::start, "broker-9002").start();
        Thread.sleep(400);

        // --- CONSUMIDORES ---
        System.out.println(">>> Conectando consumidores...");

        Thread dashThread = new Thread(() -> {
            try {
                System.out.println("[DashboardSubscriber] Iniciando dashboard de monitoramento...");
                PubSubClient dash = new PubSubClient("Dash");
                dash.addBroker("localhost", 9001);
                dash.addBroker("localhost", 9002);
                dash.onMessage((topic, payload) -> {
                    JSONObject j = new JSONObject(payload);
                    if ("temperatura".equals(topic)) {
                        System.out.println("[Dashboard] TEMPERATURA | Estacao: "
                                + j.optString("estacao") + " | Valor: "
                                + j.optDouble("valor") + " " + j.optString("unidade")
                                + " | Hora: " + j.optString("timestamp"));
                    } else if ("novo_pedido".equals(topic)) {
                        System.out.println("[Dashboard] PEDIDO | Id: " + j.optString("pedido_id")
                                + " | Produto: " + j.optString("produto")
                                + " (x" + j.optInt("quantidade") + ")"
                                + " | Preco: R$ " + j.optDouble("preco")
                                + " | Status: " + j.optString("status"));
                    }
                });
                dash.subscribe("temperatura");
                dash.subscribe("novo_pedido");
                Thread.sleep(30000);
                dash.unsubscribe("temperatura");
                dash.unsubscribe("novo_pedido");
                Thread.sleep(500);
                dash.closeAll();
                System.out.println("[DashboardSubscriber] Encerrado.");
            } catch (Exception e) { e.printStackTrace(); }
        }, "dashboard");

        Thread alertThread = new Thread(() -> {
            try {
                System.out.println("[AlertSubscriber] Iniciando sistema de alertas...");
                PubSubClient alert = new PubSubClient("Alertas");
                alert.addBroker("localhost", 9001);
                alert.addBroker("localhost", 9002);
                alert.onMessage((topic, payload) -> {
                    JSONObject j = new JSONObject(payload);
                    if ("umidade".equals(topic)) {
                        double val = j.optDouble("valor");
                        String av  = val < 50 ? "UMIDADE BAIXA!" : "Normal";
                        System.out.println("[Alertas] UMIDADE | Estacao: "
                                + j.optString("estacao") + " | Valor: " + val + " "
                                + j.optString("unidade") + " | Alerta: " + av);
                    } else if ("atualizacao_estoque".equals(topic)) {
                        int est = j.optInt("estoque_atual");
                        String av = est < 10 ? "ESTOQUE CRITICO!" : "OK";
                        System.out.println("[Alertas] ESTOQUE | Produto: "
                                + j.optString("produto") + " | Op: "
                                + j.optString("operacao")
                                + " (" + j.optInt("quantidade") + " unid.)"
                                + " | Estoque: " + est + " [" + av + "]");
                    }
                });
                alert.subscribe("umidade");
                alert.subscribe("atualizacao_estoque");
                Thread.sleep(30000);
                alert.unsubscribe("atualizacao_estoque");
                Thread.sleep(500);
                alert.closeAll();
                System.out.println("[AlertSubscriber] Encerrado.");
            } catch (Exception e) { e.printStackTrace(); }
        }, "alertas");

        dashThread.start();
        alertThread.start();
        Thread.sleep(1500);

        // --- PUBLICADORES ---
        System.out.println("\n>>> Iniciando publicadores...");

        Thread sensorThread = new Thread(() -> {
            try {
                System.out.println("\n[SensorPublisher] Iniciando estação meteorológica...");
                PubSubClient sensor = new PubSubClient("Sensor");
                sensor.addBroker("localhost", 9001);
                sensor.addBroker("localhost", 9002);
                for (int i = 0; i < 6; i++) {
                    double temp = 20 + RNG.nextDouble() * 12;
                    double umid = 40 + RNG.nextDouble() * 30;
                    String ts   = new java.util.Date().toString();

                    JSONObject t = new JSONObject();
                    t.put("valor", Math.round(temp * 10.0) / 10.0);
                    t.put("unidade", "°C");
                    t.put("estacao", "Estação-01");
                    t.put("timestamp", ts);
                    sensor.publish("temperatura", t.toString());

                    JSONObject u = new JSONObject();
                    u.put("valor", Math.round(umid * 10.0) / 10.0);
                    u.put("unidade", "%");
                    u.put("estacao", "Estação-Norte");
                    u.put("timestamp", ts);
                    sensor.publish("umidade", u.toString());

                    Thread.sleep(1000);
                }
                sensor.closeAll();
                System.out.println("[SensorPublisher] Encerrado.");
            } catch (Exception e) { e.printStackTrace(); }
        }, "sensor");

        Thread orderThread = new Thread(() -> {
            try {
                System.out.println("\n[OrderPublisher] Iniciando sistema de e-commerce...");
                PubSubClient order = new PubSubClient("Ordens");
                order.addBroker("localhost", 9001);
                order.addBroker("localhost", 9002);

                for (int i = 0; i < 6; i++) {
                    String produto = PRODUTOS[RNG.nextInt(PRODUTOS.length)];
                    int qtd = 1 + RNG.nextInt(3);
                    double preco = Math.round((100 + RNG.nextDouble() * 900) * 100.0) / 100.0;
                    String ts = new java.util.Date().toString();

                    JSONObject p = new JSONObject();
                    p.put("pedido_id", "PED-" + (1000 + i));
                    p.put("produto", produto);
                    p.put("quantidade", qtd);
                    p.put("preco", preco);
                    p.put("status", STATUS[RNG.nextInt(STATUS.length)]);
                    p.put("timestamp", ts);
                    order.publish("novo_pedido", p.toString());

                    JSONObject e = new JSONObject();
                    e.put("produto", produto);
                    e.put("operacao", "SAIDA");
                    e.put("quantidade", qtd);
                    e.put("estoque_atual", 10 + RNG.nextInt(90));
                    e.put("timestamp", ts);
                    order.publish("atualizacao_estoque", e.toString());

                    Thread.sleep(1000);
                }

                // testa o DROPPED
                JSONObject dropped = new JSONObject();
                dropped.put("dados", "isso será descartado");
                order.publish("sem_inscritos_teste", dropped.toString());
                Thread.sleep(500);

                order.closeAll();
                System.out.println("[OrderPublisher] Encerrado.");
            } catch (Exception e) { e.printStackTrace(); }
        }, "orders");

        sensorThread.start();
        Thread.sleep(200);
        orderThread.start();

        sensorThread.join();
        orderThread.join();
        dashThread.join();
        alertThread.join();

        System.out.println("========================================================");
        System.out.println("  DEMONSTRACAO CONCLUIDA COM SUCESSO!");
        System.out.println("========================================================");

        b1.shutdown();
        b2.shutdown();
        System.exit(0);
    }
}