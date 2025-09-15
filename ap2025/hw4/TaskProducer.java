package ap2025.hw4;

import java.util.Map;
import java.util.Random;

public class TaskProducer implements Runnable {
    private final Map<Priority, BlockingTaskQueue> priorityQueues;
    private final int producerId;
    private final int numberOfTasksToProduce;
    private static int taskCounter = 0;

    public volatile boolean shutdownRequested = false;

    public TaskProducer(Map<Priority, BlockingTaskQueue> priorityQueues, int producerId, int numberOfTasksToProduce) {
        this.priorityQueues = priorityQueues;
        this.producerId = producerId;
        this.numberOfTasksToProduce = numberOfTasksToProduce;
    }

    @Override
    public void run() {
        System.out.println("Producer " + producerId + " (Thread: " + Thread.currentThread().getName() + ") started.");
        Random random = new Random();
        for (int i = 0; i < numberOfTasksToProduce && !shutdownRequested; i++) {
            try {
                int taskId;
                synchronized (TaskProducer.class) {
                    taskId = taskCounter++;
                }
                Priority priority = Priority.values()[random.nextInt(Priority.values().length)];
                Task task = new Task(taskId, "Task-" + taskId, priority);
                BlockingTaskQueue queue = priorityQueues.get(priority);
                queue.put(task);
                System.out.println("Producer " + producerId + " produced " + task);
                synchronized (SchedulerMain.globalTaskNotificationLock) {
                    SchedulerMain.globalTaskNotificationLock.notifyAll();
                }
                Thread.sleep(random.nextInt(151) + 50);

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                System.err.println("Producer " + producerId + " was interrupted. Stopping production.");
                break;
            }
        }
        if (shutdownRequested) {
            System.out.println("Producer " + producerId + " received shutdown request and is stopping early.");
        }
        System.out.println("Producer " + producerId + " finished producing tasks.");
    }

    public void requestShutdown() {
        this.shutdownRequested = true;
    }
}
