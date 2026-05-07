package n4;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

public class TestAccount {
    public static void main(String[] args) {
        Account account = new AccountUnsafe(10000);
        Account.demo(account);
    }
}

// 无锁的实现
class AccountCas implements Account {
    private AtomicInteger balance;
    public AccountCas(Integer balance) {
        this.balance = new AtomicInteger(balance);
    }
    @Override
    public Integer getBalance() {
        return balance.get();
    }

    @Override
    public void withdraw(Integer amount) {

        while (true) {
            // 获取现在的最新余额
            int prev = balance.get();
            // 取款
            int next = prev - amount;
            // compareAndSet（）比较并设置。
            if (balance.compareAndSet(prev, next)) {
                break;
            }

        }
    }
}

class AccountUnsafe implements Account{
    private Integer balance;

    public AccountUnsafe(Integer balance) {
        this.balance = balance;
    }

    @Override
    public Integer getBalance() {
        synchronized (this) {
            return this.balance;
        }

    }

    @Override
    public void withdraw(Integer amount) {
        synchronized (this) {
            this.balance -= amount;
        }
    }
}

interface Account {
    // 两个抽象方法
    // 获取余额
    Integer getBalance();

    // 取款
    void withdraw(Integer amount);
    // 方法内会启动 1000 个线程，每个线程做一个 -10 元的操作。
    static void demo(Account account) {
        List<Thread> ts = new ArrayList<Thread>();
        for (int i = 0; i < 1000; i++) {
            ts.add(new Thread(() -> {
                account.withdraw(10);
            }));
        }
        for (Thread t : ts) {
            t.start();
        }
        long star = System.nanoTime();
        // 等待 1000 个线程执行结束
        for (Thread t : ts) {
            try {
                t.join();
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }
        long end = System.nanoTime();
        System.out.println(account.getBalance() + " cost " + (end - star) % 1000_000 + "ms");
    }
}
