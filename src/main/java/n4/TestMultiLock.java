package n4;

import lombok.extern.slf4j.Slf4j;

import static java.lang.Thread.sleep;

public class TestMultiLock {
    public static void main(String[] args) {
        BigRoom bigRoom = new BigRoom();
        new Thread(() -> {
            bigRoom.study();
        }, "小南").start();
        new Thread(() -> {
            bigRoom.sleepM();
        }, "小女").start();
    }
}

@Slf4j(topic = "c.BigRoom")
class BigRoom {
    private final Object sleepLock = new Object();
    private final Object studyLock = new Object();

    public void sleepM(){
        synchronized (sleepLock) {
            log.debug("sleeping 两小时");
            try {
                sleep(2000);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }
    }

    public void study() {
        synchronized (studyLock) {
            log.debug("studying 1小时");
            try {
                sleep(1000);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }
    }
}