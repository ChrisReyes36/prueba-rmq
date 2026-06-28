// ============================================================
//  CONSUMER (Consumidor) - consumer.js
//  Su trabajo: ESCUCHAR la cola y procesar cada mensaje
// ============================================================

const amqp = require("amqplib");

const QUEUE_NAME = "pedidos";
const RABBITMQ_URL = "amqp://guest:guest@localhost";

// Simulamos que procesar un pedido tarda tiempo (ej: guardar en BD)
function procesarPedido(pedido) {
  return new Promise((resolve) => {
    console.log(`  ⚙️  Procesando pedido #${pedido.id}...`);
    setTimeout(() => {
      const total = pedido.cantidad * pedido.precio;
      console.log(`  ✅ Pedido #${pedido.id} procesado. Total: $${total}`);
      resolve(total);
    }, 1500); // simula 1.5 segundos de trabajo
  });
}

async function iniciarConsumidor() {
  let connection;

  try {
    // ── PASO 1: Conectarse a RabbitMQ ─────────────────────────────
    connection = await amqp.connect(RABBITMQ_URL);
    console.log("✅ Consumidor conectado a RabbitMQ");

    // Manejar cierre inesperado de la conexión
    connection.on("error", (err) => {
      console.error("❌ Conexión perdida:", err.message);
      process.exit(1);
    });

    // ── PASO 2: Crear canal ───────────────────────────────────────
    const channel = await connection.createChannel();

    // ── PASO 3: Declarar la misma cola ───────────────────────────
    // Es buena práctica declararla también en el consumidor
    // por si se inicia antes que el productor
    await channel.assertQueue(QUEUE_NAME, { durable: true });

    // ── PASO 4: Configurar "prefetch" ─────────────────────────────
    // prefetch(1) → el consumidor solo recibe 1 mensaje a la vez.
    // No pide el siguiente hasta terminar con el actual.
    // MUY IMPORTANTE para no sobrecargar el consumidor.
    channel.prefetch(1);

    console.log(
      `👂 Escuchando mensajes en la cola "${QUEUE_NAME}"... (Ctrl+C para salir)\n`,
    );

    // ── PASO 5: Suscribirse y procesar mensajes ───────────────────
    channel.consume(QUEUE_NAME, async (msg) => {
      if (msg === null) {
        // El consumidor fue cancelado
        console.log("⚠️ Consumidor cancelado por el broker");
        return;
      }

      try {
        // Decodificar el mensaje (Buffer → string → objeto)
        const contenido = msg.content.toString();
        const pedido = JSON.parse(contenido);

        console.log(`📨 Mensaje recibido:`, pedido);

        // Procesar el pedido
        await procesarPedido(pedido);

        // ── PASO 6: Confirmar que el mensaje fue procesado ────────
        // "ack" (acknowledge) le dice a RabbitMQ:
        // "recibí y procesé este mensaje, ya puedes eliminarlo"
        // Sin ack, el mensaje vuelve a la cola cuando el consumidor se cae
        channel.ack(msg);
        console.log(`  🗑️  Mensaje confirmado (ack) y eliminado de la cola\n`);
      } catch (error) {
        console.error("❌ Error procesando mensaje:", error.message);

        // "nack" (negative acknowledge) → hubo un error
        // requeue: true  → devuelve el mensaje a la cola para reintentarlo
        // requeue: false → descarta el mensaje (o lo manda a dead letter queue)
        channel.nack(msg, false, false);
        console.log("  ↩️  Mensaje rechazado (nack) y descartado\n");
      }
    });

    // Mantener el proceso vivo
    process.on("SIGINT", async () => {
      console.log("\n🛑 Cerrando consumidor...");
      await channel.close();
      await connection.close();
      console.log("👋 Conexión cerrada. ¡Hasta luego!");
      process.exit(0);
    });
  } catch (error) {
    console.error("❌ Error iniciando consumidor:", error.message);
    if (connection) await connection.close();
    process.exit(1);
  }
}

iniciarConsumidor();
