package n8;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.AbstractQueuedSynchronizer;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;

import static java.lang.Thread.sleep;

@Slf4j(topic = "c.TestAqs")
public class TestAqs {
    public static void main(String[] args) throws InterruptedException {
        MyLock lock = new MyLock();
        new Thread(() -> {
            lock.lock();
            try {
                log.debug("locking...");
                try {
                    sleep(1000);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }finally {
                log.debug("unlocking...");
                lock.unlock();
            }
        }, "t1").start();

        new Thread(() -> {
            lock.lock();
            try {
                log.debug("locking...");
            }finally {
                log.debug("unlocking...");
                lock.unlock();
            }
        }, "t2").start();
    }
}

// 自定义锁（不可重入锁）
class MyLock implements Lock {
    // 写一个同步器类
    // 之后这个锁实现的大部分功能都是由这个同步器类完成的
    // 下面这么多抽象方法，让我们自己去实现太难了，幸好 AQS 都帮我们实现好了
    class MySynd extends AbstractQueuedSynchronizer {

        // 尝试加锁，只会尝试一次。
        @Override
        protected boolean tryAcquire(int arg) {
            // 将 state 从 0 设置为 1
            if (compareAndSetState(0, 1)) {
                // 将 OwnerThread 设置为当前线程
                setExclusiveOwnerThread(Thread.currentThread());
                return true;
            }
            return false;
        }

        @Override
        protected boolean tryRelease(int arg) {
            setExclusiveOwnerThread(null);
            // State 是 volatile 变量，所以可以防止指令重排序，所以应该将 setState(0) 放在后面。
            setState(0);
            return true;
        }

        // 是否持有独占锁
        @Override
        protected boolean isHeldExclusively() {
            return getState() == 1;
        }

        public Condition newCondition() {
            // ConditionObject 是 AQS 中提供的一个内部类，可以直接使用。
            return new ConditionObject();
        }
    }
    // 创建一个同步器类的对象
    private MySynd synd = new MySynd();

    // 我们在外面的这个自定义锁中就可以调用同步器类的方法啦。

    // 加锁，不成功会进入等待队列
    @Override
    public void lock() {
        synd.acquire(1);
    }

    // 加锁，可打断
    @Override
    public void lockInterruptibly() throws InterruptedException {
        synd.acquireInterruptibly(1);
    }

    // 尝试加锁，只尝试一次，不成功的话就返回 false。
    @Override
    public boolean tryLock() {
        return synd.tryAcquire(1);
    }

    // 尝试加锁，带超时时间。
    @Override
    public boolean tryLock(long time, TimeUnit unit) throws InterruptedException {
        return synd.tryAcquireNanos(1, unit.toNanos(time));
    }

    // 解锁
    @Override
    public void unlock() {
        synd.release(1);
    }

    // 创建条件变量
    @Override
    public Condition newCondition() {
        return synd.newCondition();
    }
}
