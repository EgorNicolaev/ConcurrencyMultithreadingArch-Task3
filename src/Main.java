void main() {
    MessageBus bus = new MessageBus();
    String[] topics = {"sports", "social", "weather"};

    // Start consumers for each topic
    for (String topic : topics) {
        new Thread(new Consumer(bus, topic)).start();
    }

    // Start producer
    new Thread(new Producer(bus, topics)).start();
}