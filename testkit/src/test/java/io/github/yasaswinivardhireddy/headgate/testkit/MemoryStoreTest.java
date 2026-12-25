package io.github.yasaswinivardhireddy.headgate.testkit;

import io.github.yasaswinivardhireddy.headgate.port.Store;
import io.github.yasaswinivardhireddy.headgate.testkit.sim.MemoryStore;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.Optional;

class MemoryStoreTest extends StoreContract {

    private final Store store = synchronizedStore(new MemoryStore(Clock.systemUTC()));

    @Override
    protected Store store() {
        return store;
    }

    /** The simulator has a single thread. The contract does not. */
    private static Store synchronizedStore(Store store) {
        return (Store) java.lang.reflect.Proxy.newProxyInstance(Store.class.getClassLoader(), new Class<?>[] {Store.class},
                (proxy, method, arguments) -> {
                    synchronized (store) {
                        try {
                            return method.invoke(store, arguments);
                        } catch (java.lang.reflect.InvocationTargetException e) {
                            throw e.getCause();
                        }
                    }
                });
    }
}
