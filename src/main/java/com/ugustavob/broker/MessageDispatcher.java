package com.ugustavob.broker;

import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

public class MessageDispatcher {

    // unidade na fila
    static class Job {
        final String topic;
        final String payload;
        final TopicManager tm;
        final ClientHandler origin;

        Job(String t, String p, TopicManager tm, ClientHandler o) {
            this.topic = t;
            this.payload = p;
            this.tm = tm;
            this.origin = o;
        }
    }

    private final LinkedBlockingQueue<Job> queue = new LinkedBlockingQueue<>();
    private final ExecutorService workers = Executors.newFixedThreadPool(2);
    private final String brokerId;
    private volatile boolean running = true;

    public MessageDispatcher(String brokerId) {
        // consumidor da fila
        this.brokerId = brokerId;
        workers.submit(this::consume);
    }

    public void enqueue(String topic, String payload, TopicManager tm, ClientHandler origin) {
        queue.offer(new Job(topic, payload, tm, origin));
    }

    private void consume() {
        while (running) {
            try {
                Job job = queue.poll(500, TimeUnit.MILLISECONDS);
                if (job == null) continue;
                Set<ClientHandler> subs = job.tm.getSubscribers(job.topic);
                if (subs == null || subs.isEmpty()) {
                    // avisa o publicador que ninguem ouviu
                    job.origin.send(Protocol.build("DROPPED", job.topic,
                            "[Dispatcher] sem inscritos, mensagem descartada"));
                    continue;
                }
                String out = Protocol.build("MESSAGE", job.topic, job.payload);
                for (ClientHandler ch : subs) {
                    ch.send(out);
                    System.out.println("[Dispatcher] Mensagem no tópico " + job.topic + " entregue para " + subs.size() + " inscritos.");
                }
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    public int queueSize() {
        return queue.size();
    }

    public void shutdown() {
        running = false;
        workers.shutdownNow();
    }
}