package ap2025.hw4;

import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;

public class BlockingTaskQueue {
    private final List<Task> queue;
    private final int capacity;

    private long nextPutTicket = 0;
    private long servingPutTicket = 0;

    private long nextTakeTicket = 0;
    private long servingTakeTicket = 0;

    public BlockingTaskQueue(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("Capacity must be positive for the queue.");
        }
        this.queue = new LinkedList<>();
        this.capacity = capacity;
    }

    public void put(Task task) throws InterruptedException {
        synchronized (this) {
            long myTicket = nextPutTicket++;
            while (queue.size() >= capacity || myTicket != servingPutTicket) {
                this.wait();
            }
            queue.add(task);
            servingPutTicket++;
            this.notifyAll();
        }
        synchronized (SchedulerMain.globalTaskNotificationLock) {
            SchedulerMain.globalTaskNotificationLock.notifyAll();
        }
    }

    public Task take() throws InterruptedException {
        Task task;
        synchronized (this) {
            long myTicket = nextTakeTicket++;
            while (true) {
                while (queue.isEmpty() || myTicket != servingTakeTicket) {
                    this.wait();
                }
                task = queue.remove(0);
                servingTakeTicket++;
                this.notifyAll();
                if (!task.isCancelled()) {
                    return task;
                }

            }
        }
    }

    public synchronized Task poll() {
        Iterator<Task> iter = queue.iterator();
        while (iter.hasNext()) {
            Task task = iter.next();
            if (task.isCancelled()) {
                iter.remove();
                this.notifyAll();
                continue;
            }
            iter.remove();
            this.notifyAll();
            return task;
        }
        return null;
    }

    public synchronized boolean isEmpty() {
        queue.removeIf(Task::isCancelled);
        return queue.isEmpty();
    }

    public synchronized int size() {
        return (int) queue.stream().filter(t -> !t.isCancelled()).count();
    }

    public void cancelTask(int taskId) {
        synchronized (this) {
            Iterator<Task> iter = queue.iterator();
            while (iter.hasNext()) {
                Task task = iter.next();
                if (task.getId() == taskId) {
                    task.cancel();
                    iter.remove();
                    this.notifyAll();
                    break;
                }
            }
        }
    }
}
