package io.github.yasaswinivardhireddy.headgate.testkit;

import io.github.yasaswinivardhireddy.headgate.port.Store;
import io.github.yasaswinivardhireddy.headgate.testkit.sim.MemoryStore;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Clock;

/** The store of the simulator keeps the same promises as the one on DynamoDB. */
class MemoryStoreTest extends StoreContract {

    private final Store store = withLock(new MemoryStore(Clock.systemUTC()));

    @Override
    protected Store store() {
        return store;
    }

    /** The simulator has a single thread. The contract does not. */
    private static Store withLock(Store store) {
        return (Store) Proxy.newProxyInstance(Store.class.getClassLoader(), new Class<?>[] {Store.class}, (proxy, method, arguments) -> {
            synchronized (store) {
                try {
                    return method.invoke(store, arguments);
                } catch (InvocationTargetException e) {
                    throw e.getCause();
                }
            }
        });
    }
}