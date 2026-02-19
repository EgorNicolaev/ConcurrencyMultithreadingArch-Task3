import java.util.Random;

class Producer implements Runnable {
    private final MessageBus bus;
    private final String[] topics;
    private final Random random = new Random();

    public Producer(MessageBus bus, String[] topics) {
        this.bus = bus;
        this.topics = topics;
    }

    @Override
    public void run() {
        int count = 0;
        while (true) {
            String topic = topics[random.nextInt(topics.length)];
            String payload = "Message " + (++count) + " for topic " + topic;
            Message message = new Message(topic, payload);
            bus.post(message);
            try {
                Thread.sleep(200 + random.nextInt(300));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }
}