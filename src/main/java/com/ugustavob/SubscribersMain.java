package com.ugustavob;

import com.ugustavob.client.PubSubClient;
import org.json.JSONObject;

import java.io.IOException;

public class SubscribersMain {

    // Tenta conectar ao broker com retries, esperando ele subir
    private static PubSubClient conectarComRetry(String nome, int maxTentativas) throws InterruptedException {
        for (int tentativa = 1; tentativa <= maxTentativas; tentativa++) {
            try {
                PubSubClient client = new PubSubClient(nome);
                client.addBroker("localhost", 9001);
                client.addBroker("localhost", 9002);
                return client;
            } catch (IOException e) {
                System.out.println("[" + nome + "] Broker ainda não disponível, tentativa "
                        + tentativa + "/" + maxTentativas + ". Aguardando 1s...");
                Thread.sleep(1000);
            }
        }
        throw new RuntimeException("Não foi possível conectar ao broker após " + maxTentativas + " tentativas.");
    }

    public static void main(String[] args) throws Exception {
        System.out.println("╔══════════════════════════════════════════╗");
        System.out.println("║             CONSUMIDORES                 ║");
        System.out.println("╚══════════════════════════════════════════╝");
        System.out.println();
        System.out.println("[SubscribersMain] Aguardando brokers ficarem disponíveis...");
        System.out.println();

        // ── NewsApp ──────────────────────────────────────────────────────────
        Thread newsAppThread = new Thread(() -> {
            try {
                PubSubClient newsApp = conectarComRetry("NewsApp", 10);

                System.out.println("[NewsApp] Conectado! Inscrevendo nos tópicos: manchete, transacao");
                System.out.println();

                newsApp.onMessage((topic, payload) -> {
                    JSONObject j = new JSONObject(payload);
                    if ("manchete".equals(topic)) {
                        System.out.println("[NewsApp] 📰 MANCHETE");
                        System.out.println("          Prioridade : " + j.optString("prioridade"));
                        System.out.println("          Título     : " + j.optString("titulo"));
                        System.out.println("          Fonte      : " + j.optString("fonte"));
                        System.out.println("          Categoria  : " + j.optString("categoria"));
                        System.out.println("          Horário    : " + j.optString("timestamp"));
                        System.out.println();
                    } else if ("transacao".equals(topic)) {
                        System.out.println("[NewsApp] 💳 TRANSAÇÃO");
                        System.out.println("          ID     : " + j.optString("tx_id"));
                        System.out.println("          Tipo   : " + j.optString("tipo"));
                        System.out.println("          Valor  : R$ " + j.optDouble("valor"));
                        System.out.println("          Status : " + j.optString("status"));
                        System.out.println();
                    }
                });

                newsApp.onNotice((action, info) -> {
                    if ("DROPPED".equals(action)) {
                        System.out.println("[NewsApp] ⚠ Mensagem descartada: " + info);
                        System.out.println();
                    }
                });

                newsApp.subscribe("manchete");
                newsApp.subscribe("transacao");

                // Fica vivo até receber sinal de encerramento
                Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                    System.out.println("[NewsApp] Encerrando inscrições...");
                    newsApp.unsubscribe("manchete");
                    newsApp.unsubscribe("transacao");
                    newsApp.closeAll();
                    System.out.println("[NewsApp] Encerrado.");
                }));

                // Mantém a thread viva indefinidamente
                Thread.currentThread().join();

            } catch (Exception e) {
                e.printStackTrace();
            }
        }, "news-app");

        // ── BankApp ──────────────────────────────────────────────────────────
        Thread bankAppThread = new Thread(() -> {
            try {
                PubSubClient bankApp = conectarComRetry("BankApp", 10);

                System.out.println("[BankApp] Conectado! Inscrevendo nos tópicos: alerta_seguranca, noticia_mercado");
                System.out.println();

                bankApp.onMessage((topic, payload) -> {
                    JSONObject j = new JSONObject(payload);
                    if ("alerta_seguranca".equals(topic)) {
                        System.out.println("[BankApp] 🔒 ALERTA DE SEGURANÇA");
                        System.out.println("          Tipo    : " + j.optString("tipo_alerta"));
                        System.out.println("          Conta   : " + j.optString("conta"));
                        System.out.println("          IP      : " + j.optString("ip"));
                        System.out.println("          Horário : " + j.optString("timestamp"));
                        System.out.println();
                    } else if ("noticia_mercado".equals(topic)) {
                        System.out.println("[BankApp] 📈 MERCADO");
                        System.out.println("          Título  : " + j.optString("titulo"));
                        System.out.println("          Impacto : " + j.optString("impacto"));
                        System.out.println("          Fonte   : " + j.optString("fonte"));
                        System.out.println();
                    }
                });

                bankApp.onNotice((action, info) -> {
                    if ("DROPPED".equals(action)) {
                        System.out.println("[BankApp] ⚠ Mensagem descartada: " + info);
                        System.out.println();
                    }
                });

                bankApp.subscribe("alerta_seguranca");
                bankApp.subscribe("noticia_mercado");

                Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                    System.out.println("[BankApp] Encerrando inscrições...");
                    bankApp.unsubscribe("alerta_seguranca");
                    bankApp.unsubscribe("noticia_mercado");
                    bankApp.closeAll();
                    System.out.println("[BankApp] Encerrado.");
                }));

                Thread.currentThread().join();

            } catch (Exception e) {
                e.printStackTrace();
            }
        }, "bank-app");

        newsAppThread.start();
        bankAppThread.start();

        System.out.println("[SubscribersMain] Consumidores ativos. Aguardando mensagens...");
        System.out.println("[SubscribersMain] Pressione CTRL+C para encerrar.");
        System.out.println();

        newsAppThread.join();
        bankAppThread.join();
    }
}