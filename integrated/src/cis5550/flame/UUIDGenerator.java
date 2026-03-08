package cis5550.flame;

import cis5550.tools.Hasher;

public class UUIDGenerator {
    private long id = 0;
    private final String seed = Hasher.hash(System.nanoTime() + ":" + System.identityHashCode(this));

    public synchronized String generateUniqueID() {
        return Hasher.hash(seed + ":" + (id++));
    }
}
