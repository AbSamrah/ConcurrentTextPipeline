import java.io.*;
import java.util.concurrent.*;

public class TextProcessingSystem {

    // Signals the threads to stop working
    private static final String POISON_PILL = "@@END_OF_STREAM@@";

    // Configurable number of consumers (Threads)
    private static final int NUM_PROCESSORS = 3;

    public static void main(String[] args) {
        // Using concurrent data structures (BlockingQueue)
        // Queue 1: Between Producer and Processors
        BlockingQueue<String> queue1 = new LinkedBlockingQueue<>(10);

        // Queue 2: Between Processors and Writer
        BlockingQueue<String> queue2 = new LinkedBlockingQueue<>(10);

        // 1. Create the Producer Thread [cite: 7, 19]
        Thread producer = new Thread(new FileProducer(queue1, "input.txt", NUM_PROCESSORS));

        // 2. Create Multiple Consumer Threads (Processors) [cite: 12, 19]
        Thread[] processors = new Thread[NUM_PROCESSORS];
        for (int i = 0; i < NUM_PROCESSORS; i++) {
            processors[i] = new Thread(new DataProcessor(queue1, queue2));
        }

        // 3. Create Single Writer Thread [cite: 17, 19]
        Thread writer = new Thread(new FileWriterConsumer(queue2, "output.txt"));

        // --- Start Execution ---
        System.out.println("Starting System...");

        producer.start();
        for (Thread p : processors) {
            p.start();
        }
        writer.start();

        try {
            // Wait for Producer to finish reading the file
            producer.join();
            System.out.println("Producer finished.");

            // Wait for all Processors to finish their work
            for (Thread p : processors) {
                p.join();
            }
            System.out.println("All Processors finished.");

            // Once all processors are dead, we know no more data is coming to Queue 2.
            // We assume the role of the main thread to tell the Writer to stop.
            queue2.put(POISON_PILL);

            // Wait for Writer to finish
            writer.join();
            System.out.println("Writer finished. Check 'output.txt' for results.");

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            e.printStackTrace();
        }
    }

    // ---------------------------------------------------------
    // COMPONENT 1: The Producer [cite: 7, 19]
    // Reads file -> Puts in Queue 1
    // ---------------------------------------------------------
    static class FileProducer implements Runnable {
        private final BlockingQueue<String> outputQueue;
        private final String fileName;
        private final int poisonPillsCount;

        public FileProducer(BlockingQueue<String> queue, String fileName, int consumers) {
            this.outputQueue = queue;
            this.fileName = fileName;
            this.poisonPillsCount = consumers;
        }

        @Override
        public void run() {
            try (BufferedReader br = new BufferedReader(new FileReader(fileName))) {
                String line;
                while ((line = br.readLine()) != null) {
                    // Simulating reading work
                    System.out.println("[Producer] Read: " + line);
                    outputQueue.put(line); // Blocks if queue is full [cite: 42]
                }

                // Send termination signals to all processors
                // We send one pill for each processor thread
                for (int i = 0; i < poisonPillsCount; i++) {
                    outputQueue.put(POISON_PILL);
                }

            } catch (IOException | InterruptedException e) {
                e.printStackTrace();
            }
        }
    }

    // ---------------------------------------------------------
    // COMPONENT 2: The Multiple Processors [cite: 12, 19]
    // Takes from Queue 1 -> Processes -> Puts in Queue 2
    // ---------------------------------------------------------
    static class DataProcessor implements Runnable {
        private final BlockingQueue<String> inputQueue;
        private final BlockingQueue<String> outputQueue;

        public DataProcessor(BlockingQueue<String> input, BlockingQueue<String> output) {
            this.inputQueue = input;
            this.outputQueue = output;
        }

        @Override
        public void run() {
            try {
                while (true) {
                    // Take from Queue 1 (Blocks if empty) [cite: 42]
                    String data = inputQueue.take();

                    // Check for stop signal
                    if (data.equals(POISON_PILL)) {
                        break; // Stop this thread
                    }

                    // Perform Processing (e.g., Simple Stemming/Cleaning) 
                    String processed = processText(data);

                    // Put result in Queue 2
                    outputQueue.put(processed);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        // A simple processing function (Cleaning and UpperCasing)
        private String processText(String text) {
            // Simulated delay for demonstration
            try { Thread.sleep(100); } catch (InterruptedException e) {}

            return text.trim().toUpperCase() + " [Processed by " + Thread.currentThread().getName() + "]";
        }
    }

    // ---------------------------------------------------------
    // COMPONENT 3: The Single Writer [cite: 17, 19]
    // Takes from Queue 2 -> Writes to File
    // ---------------------------------------------------------
    static class FileWriterConsumer implements Runnable {
        private final BlockingQueue<String> inputQueue;
        private final String fileName;

        public FileWriterConsumer(BlockingQueue<String> queue, String fileName) {
            this.inputQueue = queue;
            this.fileName = fileName;
        }

        @Override
        public void run() {
            try (BufferedWriter bw = new BufferedWriter(new FileWriter(fileName))) {
                while (true) {
                    String data = inputQueue.take();

                    if (data.equals(POISON_PILL)) {
                        break; // Stop writing
                    }

                    bw.write(data);
                    bw.newLine();
                    System.out.println("[Writer] Wrote line.");
                }
            } catch (IOException | InterruptedException e) {
                e.printStackTrace();
            }
        }
    }
}