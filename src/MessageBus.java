import java.util.List;
import java.util.Map;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.ArrayList;
import java.util.Iterator;

class MessageBus {
    // Map of topic to list of consumers
    private final Map<String, List<Consumer>> topicConsumers = new HashMap<>();
    // Custom message queue
    private final List<Message> messageQueue = new LinkedList<>();
    private final Object lock = new Object();

    // Register a consumer for a topic
    public void subscribe(String topic, Consumer consumer) {
        synchronized (lock) {
            topicConsumers.computeIfAbsent(topic, k -> new ArrayList<>()).add(consumer);
        }
    }

    // Post a message to the bus
    public void post(Message message) {
        synchronized (lock) {
            messageQueue.add(message);
            lock.notifyAll();
        }
    }

    // Consumer calls this to get the next message for its topic
    public Message take(String topic) throws InterruptedException {
        synchronized (lock) {
            while (true) {
                Iterator<Message> iterator = messageQueue.iterator();
                while (iterator.hasNext()) {
                    Message msg = iterator.next();
                    if (msg.getTopic().equals(topic)) {
                        iterator.remove();
                        return msg;
                    }
                }
                lock.wait();
            }
        }
    }
}
