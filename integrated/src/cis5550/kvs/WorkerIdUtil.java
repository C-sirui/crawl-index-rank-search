package cis5550.kvs;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

final class WorkerIdUtil {

    private static final char[] ALPHABET = "abcdefghijklmnopqrstuvwxyz".toCharArray();
    private static final int ID_WIDTH = 5;

    private WorkerIdUtil() {
    }

    static List<String> plannedIds(int count) {
        if (count < 1) {
            throw new IllegalArgumentException("Worker count must be positive.");
        }

        long spaceSize = 1L;
        for (int index = 0; index < ID_WIDTH; index++) {
            spaceSize *= ALPHABET.length;
        }
        if (count > spaceSize) {
            throw new IllegalArgumentException("Worker count exceeds supported ID space.");
        }

        List<String> ids = new ArrayList<>(count);
        for (int index = 0; index < count; index++) {
            long slot = (index * spaceSize) / count;
            ids.add(toAlphabetId(slot));
        }
        return ids;
    }

    static String randomId() {
        char[] buffer = new char[ID_WIDTH];
        ThreadLocalRandom random = ThreadLocalRandom.current();
        for (int index = 0; index < buffer.length; index++) {
            buffer[index] = ALPHABET[random.nextInt(ALPHABET.length)];
        }
        return new String(buffer);
    }

    private static String toAlphabetId(long value) {
        char[] buffer = new char[ID_WIDTH];
        for (int index = ID_WIDTH - 1; index >= 0; index--) {
            buffer[index] = ALPHABET[(int) (value % ALPHABET.length)];
            value /= ALPHABET.length;
        }
        return new String(buffer);
    }
}
