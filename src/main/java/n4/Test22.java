package n4;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

@Slf4j(topic = "c.Test22")
public class Test22 {
    private static ReentrantLock lock = new ReentrantLock();
    public static void main(String[] args) {
        Thread t1 = new Thread(() -> {
            log.debug("尝试获取锁");

            // 如果获取失败
            try {
                if (!lock.tryLock(2, TimeUnit.SECONDS)) {
                    log.debug("获取不到锁");
                    return;
                }
            } catch (InterruptedException e) {
                e.printStackTrace();
                log.debug("获取不到锁");
                return;
            }
            // 走到这里说明获取锁成功了
            // 执行同步代码块
            try {
                log.debug("获取锁成功！");
            }finally {
                lock.unlock();
            }
        }, "t1");

        lock.lock();
        log.debug("获得到锁。");
        t1.start();
    }
}
