// ============================================================
//  PRODUCER (Productor) - producer.js
//  Su trabajo: conectarse a RabbitMQ y ENVIAR mensajes a la cola
// ============================================================

const amqp = require("amqplib");

// Nombre de la cola donde vamos a enviar los mensajes
const QUEUE_NAME = "pedidos";

// URL de conexión a RabbitMQ
// Si lo tienes en Docker: 'amqp://localhost'
// Con usuario y contraseña: 'amqp://usuario:password@localhost'
const RABBITMQ_URL = "amqp://guest:guest@localhost";

async function enviarPedido(pedido) {
  let connection;

  try {
    // ── PASO 1: Conectarse al servidor de RabbitMQ ──────────────
    connection = await amqp.connect(RABBITMQ_URL);
    console.log("✅ Conectado a RabbitMQ");

    // ── PASO 2: Crear un "canal" de comunicación ─────────────────
    // El canal es como un hilo dentro de la conexión.
    // Puedes tener muchos canales en una sola conexión.
    const channel = await connection.createChannel();
    console.log("📡 Canal creado");

    // ── PASO 3: Declarar la cola ──────────────────────────────────
    // "assertQueue" crea la cola si no existe, o la reutiliza si ya existe.
    // { durable: true } → la cola SOBREVIVE si RabbitMQ se reinicia
    await channel.assertQueue(QUEUE_NAME, { durable: true });
    console.log(`📦 Cola "${QUEUE_NAME}" lista`);

    // ── PASO 4: Serializar y enviar el mensaje ────────────────────
    // RabbitMQ trabaja con Buffers (bytes), así que convertimos a JSON → string → Buffer
    const mensaje = JSON.stringify(pedido);
    const buffer = Buffer.from(mensaje);

    channel.sendToQueue(
      QUEUE_NAME, // destino
      buffer, // contenido del mensaje
      {
        persistent: true, // el mensaje sobrevive si RabbitMQ se reinicia
        contentType: "application/json",
      },
    );

    console.log(`📤 Pedido enviado:`, pedido);

    // ── PASO 5: Esperar a que el buffer se vacíe y cerrar ─────────
    // waitForConfirms() asegura que el mensaje llegó al broker
    await channel.close();
    await connection.close();
    console.log("🔌 Conexión cerrada limpiamente\n");
  } catch (error) {
    console.error("❌ Error en el productor:", error.message);
    if (connection) await connection.close();
    process.exit(1);
  }
}

// ── Simulamos el envío de 3 pedidos ───────────────────────────
async function main() {
  const pedidos = [
    { id: 1, producto: "Laptop", cantidad: 2, precio: 1500 },
    { id: 2, producto: "Mouse", cantidad: 5, precio: 25 },
    { id: 3, producto: "Teclado", cantidad: 3, precio: 80 },
  ];

  console.log("🚀 Iniciando productor...\n");

  for (const pedido of pedidos) {
    await enviarPedido(pedido);
  }

  console.log("✨ Todos los pedidos fueron enviados a la cola");
}

main();
