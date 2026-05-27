const { Kafka } = require('kafkajs');
const fs = require('fs');
const path = require('path');

// 1. Load the Aiven security certificates from your directory
const caCert = fs.readFileSync(path.resolve(__dirname, './ca.pem'), 'utf-8');
const clientCert = fs.readFileSync(path.resolve(__dirname, './service.cert'), 'utf-8');
const clientKey = fs.readFileSync(path.resolve(__dirname, './service.key'), 'utf-8');

console.log('caCert', caCert);


// 2. Initialize the cloud Kafka client
const kafka = new Kafka({
  clientId: 'ticketing-platform-producer',
  // Replace this with your exact Aiven Service URI string
  brokers: ['kafka-31fcf4cb-perumal21jp-f217.g.aivencloud.com:14152'], 
  ssl: {
    ca: [caCert],
    cert: clientCert,
    key: clientKey,
  },
});

const producer = kafka.producer();

// 3. Helper function to publish lifecycle events
async function publishTicketEvent(ticketId, status, payloadDetails) {
  try {
    const eventMessage = {
      ticketId,
      status,
      details: payloadDetails,
      createdAt: new Date().toISOString()
    };

    // Dispatch payload to cloud stream
    await producer.send({
      topic: 'tickets-lifecycle',
      messages: [
        {
          key: ticketId, // Magic key: strictly locks this ticket to a single partition log
          value: JSON.stringify(eventMessage),
        },
      ],
    });

    console.log(`[Cloud Producer] Successfully sent "${status}" status for Ticket: ${ticketId}`);
  } catch (error) {
    console.error(`[Error] Failed to emit event for ${ticketId}:`, error);
  }
}

// 4. Connect and execute simulation
async function run() {
  console.log('Connecting to Aiven Cloud Kafka...');
  await producer.connect();
  console.log('Connected successfully!');

  // Simulate ticket actions
  await publishTicketEvent('TICKET-999', 'CREATED', { title: 'Network interface failing', priority: 'HIGH' });
  
  setTimeout(async () => {
    await publishTicketEvent('TICKET-999', 'ASSIGNED', { assignedAgent: 'Agent_Perumal' });
  }, 3000);
}

run().catch(console.error);

// Clean up connections on app termination
process.on('SIGINT', async () => {
  await producer.disconnect();
  process.exit(0);
});