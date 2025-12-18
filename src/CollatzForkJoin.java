import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RecursiveTask;

public class CollatzForkJoin {
    // Обсяг обчислень
    public static final int N = 100_000_000;

    public static final int THRESHOLD = 1_000_000;

    public static void main(String[] args) {
        long start = System.currentTimeMillis();

        System.out.println("Запуск оптимізованого ForkJoin на " +
                Runtime.getRuntime().availableProcessors() + " ядрах.");

        // Використовуємо загальний пул (commonPool)
        CollatzTask mainTask = new CollatzTask(1, N);
        long total = ForkJoinPool.commonPool().invoke(mainTask);

        long end = System.currentTimeMillis();
        double average = (double) total / N;

        System.out.println("--- Результати (Optimized ForkJoin) ---");
        System.out.println("Всього: " + N);
        System.out.println("Загальна сума кроків: " + total);
        System.out.println("Середня кількість: " + average);
        System.out.println("Час виконання: " + (end - start) + " мс");
    }
}

class CollatzTask extends RecursiveTask<Long> {
    private final int startNum;
    private final int endNum;

    public CollatzTask(int startNum, int endNum) {
        this.startNum = startNum;
        this.endNum = endNum;
    }

    @Override
    protected Long compute() {
        int length = endNum - startNum;

        if (length <= CollatzForkJoin.THRESHOLD) {
            return computeSequentially();
        }

        int mid = startNum + length / 2;

        CollatzTask leftTask = new CollatzTask(startNum, mid);
        leftTask.fork();

        long rightResult = new CollatzTask(mid + 1, endNum).compute();

        long leftResult = leftTask.join(); // Чекаємо на результат від іншого потоку

        return leftResult + rightResult;
    }

    private long computeSequentially() {
        long sum = 0;
        for (int i = startNum; i <= endNum; i++) {
            sum += calculateSteps(i);
        }
        return sum;
    }

    private long calculateSteps(long number) {
        int steps = 0;
        // Гіпотеза Коллатца: використовуємо довгі числа (long), щоб уникнути переповнення
        while (number != 1) {
            if ((number & 1) == 0) {
                number >>= 1;
            } else {
                number = number * 3 + 1;
            }
            steps++;
        }
        return steps;
    }
}