# 📬 ProjetoPubSub

Sistema de mensageria **Publish/Subscribe** implementado do zero em Java puro, sem frameworks externos. Dois brokers TCP rodam em paralelo e roteiam mensagens entre publicadores e consumidores por meio de tópicos — tudo em processos separados, cada um com seu próprio terminal.

---

O cliente escolhe em qual broker operar via **hash do nome do tópico** — garantindo que `SUBSCRIBE` e `PUBLISH` de um mesmo tópico sempre encontrem o mesmo broker.

---

## 🗂️ Estrutura de arquivos

```
ProjetoPubSub/
├── pom.xml
└── src/main/java/com/ugustavob/
    │
    ├── BrokerMain.java          ← Terminal 1: sobe os dois brokers
    ├── SubscribersMain.java     ← Terminal 2: NewsApp + BankApp (consumidores)
    ├── PublishersMain.java      ← Terminal 3: NewsPortal + BankSystem (publicadores)
    │
    ├── broker/
    │   ├── Broker.java          ← ServerSocket + pool de threads
    │   ├── ClientHandler.java   ← Atendente de cada conexão TCP
    │   ├── MessageDispatcher.java ← Fila + workers de entrega
    │   ├── Protocol.java        ← Serialização/desserialização JSON
    │   └── TopicManager.java    ← Mapa tópico → inscritos
    │
    └── client/
        ├── PubSubClient.java    ← API de alto nível (subscribe/publish)
        └── BrokerConnection.java ← Conexão TCP + thread leitora
```

---

## 📨 Tópicos e fluxo de mensagens

| Tópico              | Publicador    | Consumidores            |
|---------------------|---------------|-------------------------|
| `manchete`          | NewsPortal    | NewsApp                 |
| `noticia_mercado`   | NewsPortal    | BankApp                 |
| `transacao`         | BankSystem    | NewsApp                 |
| `alerta_seguranca`  | BankSystem    | BankApp                 |

Mensagens publicadas em tópicos sem nenhum inscrito retornam `DROPPED` ao publicador.

---

## 🔌 Protocolo

Toda comunicação usa **JSON de uma linha** com três campos fixos:

```json
{ "action": "PUBLISH", "topic": "manchete", "payload": "..." }
```

| Direction          | Action        | Significado                        |
|--------------------|---------------|------------------------------------|
| Cliente → Broker   | `SUBSCRIBE`   | Inscrever no tópico                |
| Cliente → Broker   | `UNSUBSCRIBE` | Cancelar inscrição                 |
| Cliente → Broker   | `PUBLISH`     | Publicar mensagem                  |
| Broker → Cliente   | `CONNECTED`   | Confirmação de conexão + ID        |
| Broker → Cliente   | `ACK_SUB`     | Inscrição confirmada               |
| Broker → Cliente   | `ACK_UNSUB`   | Cancelamento confirmado            |
| Broker → Cliente   | `ACK_PUB`     | Publicação recebida (assíncrona)   |
| Broker → Cliente   | `MESSAGE`     | Entrega de mensagem ao inscrito    |
| Broker → Cliente   | `DROPPED`     | Nenhum inscrito encontrado         |

---

## ⚙️ Pré-requisitos

| Ferramenta | Versão mínima |
|------------|---------------|
| Java (JDK) | 21            |
| Maven      | 3.8+          |

---

## 🚀 Como executar

> **Importante:** abra **três terminais separados** na raiz do projeto e execute na ordem abaixo.

### 1. Compilar o projeto (faça isso uma vez)

```bash
mvn compile
```

---

### Terminal 1 — Brokers

```bash
mvn exec:java -Dexec.mainClass="com.ugustavob.BrokerMain"
```

Deixe este terminal **aberto e rodando**.

---

### Terminal 2 — Consumidores

```bash
mvn exec:java -Dexec.mainClass="com.ugustavob.SubscribersMain"
```

> Se o broker ainda não estiver no ar, o cliente tenta reconectar automaticamente até 10 vezes com intervalo de 1 segundo.

Deixe este terminal **aberto e rodando**.

---

### Terminal 3 — Publicadores

```bash
mvn exec:java -Dexec.mainClass="com.ugustavob.PublishersMain"
```

Este terminal **encerra sozinho** após todas as publicações.

---

### O que você verá no Terminal 2 enquanto o Terminal 3 publica

```
[NewsApp] 📰 MANCHETE
          Prioridade : BREAKING
          Título     : Banco Central anuncia nova taxa Selic
          Fonte      : G1
          Categoria  : Economia
          Horário    : Wed May 13 10:42:01 BRT 2026

[BankApp] 🔒 ALERTA DE SEGURANÇA
          Tipo    : LOGIN_NOVO_DISPOSITIVO
          Conta   : ****1234
          IP      : 189.34.12.77
          Horário : Wed May 13 10:42:01 BRT 2026

[NewsApp] 💳 TRANSAÇÃO
          ID     : TX-100000
          Tipo   : PIX
          Valor  : R$ 1234.56
          Status : APROVADA
```

---

## 🛠️ Dependências

```xml
<dependency>
    <groupId>org.json</groupId>
    <artifactId>json</artifactId>
    <version>20240303</version>
</dependency>
```

Apenas `org.json` para serialização/desserialização de JSON. Sem Spring, sem Netty, sem qualquer framework de mensageria.

---

## 📄 Licença

Projeto acadêmico de livre uso.