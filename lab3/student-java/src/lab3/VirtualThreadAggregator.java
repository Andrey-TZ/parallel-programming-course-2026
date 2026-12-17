package lab3;

import java.util.concurrent.Executors;

public class VirtualThreadAggregator extends StudentAggregator {
    public VirtualThreadAggregator(Kit kit) {
        super(kit, Executors.newVirtualThreadPerTaskExecutor());
    }
}
