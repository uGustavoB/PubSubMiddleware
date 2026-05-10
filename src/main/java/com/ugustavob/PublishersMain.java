package com.ugustavob;

import com.ugustavob.client.PubSubClient;
import org.json.JSONObject;

import java.io.IOException;
import java.util.Random;

public class PublishersMain {

    static final String[] CATEGORIAS  = {"Tecnologia", "Economia", "Esportes", "Política", "Ciência"};
    static final String[] FONTES      = {"G1", "Folha", "UOL", "CNN Brasil", "BBC Brasil"};
    static final String[] PRIORIDADES = {"URGENTE", "NORMAL", "BREAKING"};
    static final String[] TIPOS_TX    = {"PIX", "TED", "DOC", "BOLETO", "CARTAO_DEBITO"};
    static final String[] STATUS_TX   = {"APROVADA", "PENDENTE", "RECUSADA"};
    static final String[] ALERTAS_SEC = {"LOGIN_NOVO_DISPOSITIVO", "SENHA_ALTERADA", "CARTAO_BLOQUEADO", "TENTATIVA_SUSPEITA"};
    static final String[] CONTAS      = {"****1234", "****5678", "****9012", "****3456"};
    static final String[] IPS         = {"189.34.12.77", "201.55.98.12", "177.23.45.6", "192.168.0.105"};

    static final Random RNG = new Random();

    // Tenta conectar ao broker com retries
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
        System.out.println("║             PUBLICADORES                 ║");
        System.out.println("╚══════════════════════════════════════════╝");
        System.out.println();
        System.out.println("[PublishersMain] Aguardando brokers e consumidores ficarem prontos...");
        System.out.println("[PublishersMain] (dica: inicie BrokerMain e SubscribersMain antes)");
        System.out.println();

        // Dá um tempo para o operador iniciar os consumidores, caso ainda não tenha feito
        Thread.sleep(3000);

        // ── NewsPortal ───────────────────────────────────────────────────────
        Thread newsPortalThread = new Thread(() -> {
            try {
                PubSubClient newsPortal = conectarComRetry("NewsPortal", 10);

                System.out.println("[NewsPortal] Conectado! Iniciando publicações...");
                System.out.println();

                newsPortal.onNotice((action, info) -> {
                    if ("DROPPED".equals(action)) {
                        System.out.println("[NewsPortal] ⚠ DROPPED — nenhum inscrito recebeu: " + info);
                        System.out.println();
                    }
                });

                String[] titulos = {
                        "Banco Central anuncia nova taxa Selic",
                        "Ibovespa fecha em alta de 2,3% após dados do PIB",
                        "Governo lança programa de crédito para pequenas empresas",
                        "Inflação recua pelo terceiro mês consecutivo",
                        "Dólar cai frente ao real com entrada de capital estrangeiro",
                        "Nova regulamentação das fintechs entra em vigor"
                };
                String[] impactos = {"POSITIVO", "NEGATIVO", "NEUTRO"};

                for (int i = 0; i < 6; i++) {
                    String fonte     = FONTES[RNG.nextInt(FONTES.length)];
                    String categoria = CATEGORIAS[RNG.nextInt(CATEGORIAS.length)];
                    String titulo    = titulos[i % titulos.length];
                    String ts        = new java.util.Date().toString();

                    JSONObject manchete = new JSONObject();
                    manchete.put("titulo", titulo);
                    manchete.put("fonte", fonte);
                    manchete.put("categoria", categoria);
                    manchete.put("prioridade", PRIORIDADES[RNG.nextInt(PRIORIDADES.length)]);
                    manchete.put("timestamp", ts);
                    newsPortal.publish("manchete", manchete.toString());
                    System.out.println("[NewsPortal] → publicou manchete: \"" + titulo + "\"");

                    JSONObject mercado = new JSONObject();
                    mercado.put("titulo", titulo);
                    mercado.put("fonte", fonte);
                    mercado.put("impacto", impactos[RNG.nextInt(impactos.length)]);
                    mercado.put("timestamp", ts);
                    newsPortal.publish("noticia_mercado", mercado.toString());
                    System.out.println("[NewsPortal] → publicou noticia_mercado");
                    System.out.println();

                    Thread.sleep(1500);
                }

                newsPortal.closeAll();
                System.out.println("[NewsPortal] Todas as publicações concluídas. Encerrado.");
                System.out.println();

            } catch (Exception e) {
                e.printStackTrace();
            }
        }, "news-portal");

        // ── BankSystem ───────────────────────────────────────────────────────
        Thread bankSystemThread = new Thread(() -> {
            try {
                // Pequeno offset para os logs não se misturarem logo no início
                Thread.sleep(500);

                PubSubClient bankSystem = conectarComRetry("BankSystem", 10);

                System.out.println("[BankSystem] Conectado! Iniciando publicações...");
                System.out.println();

                bankSystem.onNotice((action, info) -> {
                    if ("DROPPED".equals(action)) {
                        System.out.println("[BankSystem] ⚠ DROPPED — nenhum inscrito recebeu: " + info);
                        System.out.println();
                    }
                });

                for (int i = 0; i < 6; i++) {
                    String tipo   = TIPOS_TX[RNG.nextInt(TIPOS_TX.length)];
                    double valor  = Math.round((50 + RNG.nextDouble() * 4950) * 100.0) / 100.0;
                    String status = STATUS_TX[RNG.nextInt(STATUS_TX.length)];
                    String conta  = CONTAS[RNG.nextInt(CONTAS.length)];
                    String ts     = new java.util.Date().toString();

                    JSONObject tx = new JSONObject();
                    tx.put("tx_id", "TX-" + (100000 + i));
                    tx.put("tipo", tipo);
                    tx.put("valor", valor);
                    tx.put("conta_origem", conta);
                    tx.put("status", status);
                    tx.put("timestamp", ts);
                    bankSystem.publish("transacao", tx.toString());
                    System.out.println("[BankSystem] → publicou transacao TX-" + (100000 + i)
                            + " (" + tipo + " R$ " + valor + " — " + status + ")");

                    JSONObject alerta = new JSONObject();
                    alerta.put("tipo_alerta", ALERTAS_SEC[RNG.nextInt(ALERTAS_SEC.length)]);
                    alerta.put("conta", conta);
                    alerta.put("ip", IPS[RNG.nextInt(IPS.length)]);
                    alerta.put("timestamp", ts);
                    bankSystem.publish("alerta_seguranca", alerta.toString());
                    System.out.println("[BankSystem] → publicou alerta_seguranca para conta " + conta);
                    System.out.println();

                    Thread.sleep(1500);
                }

                // testa DROPPED intencionalmente
                System.out.println("[BankSystem] Testando tópico sem inscritos...");
                JSONObject dropped = new JSONObject();
                dropped.put("dados", "relatório interno sem assinantes");
                bankSystem.publish("relatorio_interno_teste", dropped.toString());

                Thread.sleep(800);
                bankSystem.closeAll();
                System.out.println("[BankSystem] Encerrado.");

            } catch (Exception e) {
                e.printStackTrace();
            }
        }, "bank-system");

        newsPortalThread.start();
        bankSystemThread.start();

        newsPortalThread.join();
        bankSystemThread.join();

        System.out.println();
        System.out.println("╔══════════════════════════════════════════╗");
        System.out.println("║    PUBLICAÇÕES CONCLUÍDAS COM SUCESSO!   ║");
        System.out.println("╚══════════════════════════════════════════╝");
        System.out.println();
        System.out.println("[PublishersMain] Você pode encerrar os outros terminais com CTRL+C.");
    }
}