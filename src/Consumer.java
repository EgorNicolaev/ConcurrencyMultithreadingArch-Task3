class Consumer implements Runnable {
    private final MessageBus bus;
    private final String topic;

    public Consumer(MessageBus bus, String topic) {
        this.bus = bus;
        this.topic = topic;
        bus.subscribe(topic, this);
    }

    @Override
    public void run() {
        while (true) {
            try {
                Message message = bus.take(topic);
                System.out.println("[" + topic + " Consumer] Received: " + message.getPayload());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }
}