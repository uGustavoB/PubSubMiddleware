package com.ugustavob;

import com.ugustavob.broker.Broker;

public class BrokerMain {

    public static void main(String[] args) {
        System.out.println("╔══════════════════════════════════════════╗");
        System.out.println("║           SERVIDOR DE BROKERS            ║");
        System.out.println("╚══════════════════════════════════════════╝");
        System.out.println();

        Broker b1 = new Broker(9001);
        Broker b2 = new Broker(9002);

        Thread t1 = new Thread(b1::start, "broker-9001");
        Thread t2 = new Thread(b2::start, "broker-9002");

        t1.start();
        t2.start();

        // Encerra os brokers limpo ao receber CTRL+C
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println();
            System.out.println("[BrokerMain] Sinal de encerramento recebido. Desligando brokers...");
            b1.shutdown();
            b2.shutdown();
            System.out.println("[BrokerMain] Brokers encerrados. Até mais!");
        }));

        System.out.println("[BrokerMain] Brokers no ar nas portas 9001 e 9002.");
        System.out.println("[BrokerMain] Pressione CTRL+C para encerrar.");
        System.out.println();

        // Mantém a thread principal viva enquanto os brokers rodam
        try {
            t1.join();
            t2.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}