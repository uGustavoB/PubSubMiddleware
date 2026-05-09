package com.ugustavob.broker;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class Broker {

    private final int port;
    private final String id;
    private final ExecutorService pool;
    private final TopicManager topics;
    private final MessageDispatcher dispatcher;
    private volatile boolean running = true;
    private final AtomicInteger clientCounter = new AtomicInteger(0);

    public Broker(int port) {
        this.port = port;
        this.id = "B" + port;
        this.pool = Executors.newCachedThreadPool();
        this.topics = new TopicManager(id);
        this.dispatcher = new MessageDispatcher(id);
    }

    public void start() {
        // status periodico em background
        Thread status = new Thread(() -> {
            while (running) {
                try {
                    Thread.sleep(10000);
                    System.out.println("[Broker:" + port + "] topicos ativos=" + topics.size()
                            + " fila=" + dispatcher.queueSize());
                } catch (InterruptedException e) {
                    return;
                }
            }
        }, "status-" + port);
        status.setDaemon(true);
        status.start();

        try (ServerSocket server = new ServerSocket(port)) {
            System.out.println("[Broker:" + port + "] no ar");
            while (running) {
                Socket sock = server.accept();
                int num = clientCounter.incrementAndGet();
                ClientHandler handler = new ClientHandler(sock, num, topics, dispatcher, id);
                pool.submit(handler);
            }
        } catch (IOException e) {
            if (running) System.err.println("[Broker:" + port + "] " + e.getMessage());
        }
        System.out.println("[Broker-" + id + "] Encerrado.");
    }

    public void shutdown() {
        running = false;
        dispatcher.shutdown();
        pool.shutdownNow();
        try {
            pool.awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException ignored) {

        }
    }

    public static void main(String[] args) {
        int p = args.length > 0 ? Integer.parseInt(args[0]) : 8001;
        new Broker(p).start();
    }
}