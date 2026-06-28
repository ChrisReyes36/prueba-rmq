# 🐰 RabbitMQ con Node.js — Guía Paso a Paso

## Archivos del proyecto

```
rabbitmq-management/
├── package.json          # Dependencias
├── docker-compose.yml    # Levanta RabbitMQ en Docker
├── producer.js           # ENVÍA mensajes a la cola
├── consumer.js           # RECIBE y procesa mensajes
└── demo-exchanges.js     # Ejemplo avanzado: Exchanges
```

---

## 1. Instalar RabbitMQ con Docker

```bash
docker compose up -d
```

Luego abre el panel web de administración:
👉 http://localhost:15672
- Usuario: `guest`
- Contraseña: `guest`

---

## 2. Instalar dependencias Node

```bash
yarn install
```

La librería que usamos es `amqplib` — el cliente AMQP oficial para Node.js.

---

## 3. Correr el consumidor (en una terminal)

```bash
yarn consumer
```

El consumidor se queda escuchando la cola. Verás:
```
✅ Consumidor conectado a RabbitMQ
👂 Escuchando mensajes en la cola "pedidos"...
```

---

## 4. Correr el productor (en OTRA terminal)

```bash
yarn producer
```

Verás cómo el productor envía 3 pedidos y el consumidor los procesa de uno en uno.

---

## 5. Ejemplo avanzado: Exchanges

```bash
node demo-exchanges.js
```

---

## Conceptos clave

| Concepto | Qué es |
|---|---|
| **Connection** | Conexión TCP al servidor RabbitMQ |
| **Channel** | Canal virtual dentro de la conexión (más eficiente que abrir múltiples conexiones) |
| **Queue** | Cola donde se almacenan los mensajes |
| **Exchange** | Router que decide a qué colas enviar los mensajes |
| **Routing Key** | "Etiqueta" del mensaje que usa el Exchange para rutear |
| **Binding** | Enlace entre Exchange y Queue |
| **ack** | Confirmación de que el mensaje fue procesado (se elimina de la cola) |
| **nack** | Rechazo del mensaje (vuelve a la cola o se descarta) |
| **prefetch** | Cuántos mensajes puede recibir el consumidor a la vez sin confirmar |
| **durable** | La cola/mensaje sobrevive a reinicios de RabbitMQ |
| **persistent** | El mensaje se guarda en disco (no solo en memoria) |

---

## Flujo visual

```
                    ┌─────────────┐
                    │  RabbitMQ   │
                    │             │
Producer ──────────▶│  [Exchange] │
                    │      │      │
                    │  (routing)  │
                    │      │      │
                    │   [Queue]   │──────────▶ Consumer
                    │             │
                    └─────────────┘
```

---

## Tipos de Exchange

```
direct  → routing key exacta       "email" → cola.email
fanout  → broadcast a todas        "" → todas las colas enlazadas
topic   → patrones con wildcards   "pagos.*", "*.error", "#"
headers → por cabeceras del msg    { type: "pdf" }
```