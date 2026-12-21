package org.apache.iotdb.api.test.tree.session;

import org.apache.iotdb.api.test.utils.PrepareConnection;
import org.apache.iotdb.api.test.utils.ReadConfig;
import org.apache.iotdb.isession.ISession;
import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.isession.pool.ITableSessionPool;
import org.apache.iotdb.isession.pool.SessionDataSetWrapper;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.session.Session;
import org.apache.iotdb.session.pool.SessionPool;
import org.apache.iotdb.session.pool.TableSessionPoolBuilder;
import org.apache.tsfile.enums.TSDataType;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * TDB-934 自动化用例：SessionPool / TableSessionPool 新增 coreSize 与 maxIdleTimeInMs。
 *
 * <p>对应 PLM 用例 TimechoDB-13704..13719 中的自动用例；使用公开 API 借还连接，
 * 通过反射仅观察连接池内部 size/queue/idleEvictor 用于精确断言，不依赖测试机外部命令。
 */
public class TestSessionPoolIdleConfig {
  private static ReadConfig config;
  private static String host;
  private static int port;
  private static String user;
  private static String password;
  private static String nodeUrl;

  private interface BoolCond {
    boolean get() throws Exception;
  }

  @BeforeClass
  public void beforeClass() throws Exception {
    config = ReadConfig.getInstance();
    host = config.getValue("host");
    port = Integer.parseInt(config.getValue("port"));
    user = config.getValue("user");
    password = config.getValue("password");
    nodeUrl = host + ":" + port;
  }

  @AfterClass
  public void afterClass() {
    // 仅清理本类资源；每个用例自己负责 finally 清理库/表
  }

  private static void check(boolean cond, String message) {
    if (!cond) {
      throw new AssertionError(message);
    }
  }

  private static SessionPool.Builder baseBuilder(int maxSize) {
    return new SessionPool.Builder()
        .host(host)
        .port(port)
        .user(user)
        .password(password)
        .maxSize(maxSize)
        .enableAutoFetch(false);
  }

  private static List<String> nodeUrls() {
    return Collections.singletonList(nodeUrl);
  }

  private static Object getField(Object o, String name) throws Exception {
    Class<?> c = o.getClass();
    while (c != null) {
      try {
        Field f = c.getDeclaredField(name);
        f.setAccessible(true);
        return f.get(o);
      } catch (NoSuchFieldException e) {
        c = c.getSuperclass();
      }
    }
    throw new NoSuchFieldException(name + " on " + o.getClass().getName());
  }

  private static int sizeOf(SessionPool p) throws Exception {
    return ((Number) getField(p, "size")).intValue();
  }

  private static boolean closedOf(SessionPool p) throws Exception {
    return (Boolean) getField(p, "closed");
  }

  private static Object evictorOf(SessionPool p) throws Exception {
    return getField(p, "idleEvictor");
  }

  private static List<ISession> queueSessions(SessionPool p) throws Exception {
    Object q = getField(p, "queue");
    List<ISession> res = new ArrayList<>();
    for (Object e : (Iterable<?>) q) {
      res.add((ISession) getField(e, "session"));
    }
    return res;
  }

  private static int occupiedSize(SessionPool p) throws Exception {
    return ((java.util.Map<?, ?>) getField(p, "occupied")).size();
  }

  private static int queueSize(SessionPool p) throws Exception {
    return ((java.util.Collection<?>) getField(p, "queue")).size();
  }

  private static int evictorThreads() {
    int n = 0;
    for (Thread t : Thread.getAllStackTraces().keySet()) {
      if (t.isAlive() && t.getName().contains("SessionPoolIdleEvictor")) {
        n++;
      }
    }
    return n;
  }

  private static boolean waitUntil(BoolCond cond, long timeoutMs) throws Exception {
    long end = System.currentTimeMillis() + timeoutMs;
    while (System.currentTimeMillis() < end) {
      if (cond.get()) {
        return true;
      }
      Thread.sleep(100);
    }
    return cond.get();
  }

  private static void waitThreadsZero(long timeoutMs) throws Exception {
    waitUntil(() -> evictorThreads() == 0, timeoutMs);
  }

  private static void queryOnce(SessionPool pool) throws Exception {
    SessionDataSetWrapper w = pool.executeQueryStatement("show version");
    try {
      while (w.hasNext()) {
        w.next();
      }
    } finally {
      try {
        pool.closeResultSet(w);
      } catch (Throwable ignored) {
      }
    }
  }

  private static List<ISession> concurrentQueries(SessionPool pool, int n) throws Exception {
    CountDownLatch start = new CountDownLatch(1);
    CountDownLatch borrowed = new CountDownLatch(n);
    CountDownLatch release = new CountDownLatch(1);
    List<ISession> sessions = Collections.synchronizedList(new ArrayList<>());
    List<Throwable> errs = Collections.synchronizedList(new ArrayList<>());
    List<Thread> threads = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      Thread t = new Thread(() -> {
        try {
          start.await();
          SessionDataSetWrapper w = pool.executeQueryStatement("show version");
          sessions.add(w.getSession());
          borrowed.countDown();
          release.await();
          try {
            while (w.hasNext()) {
              w.next();
            }
          } finally {
            try {
              pool.closeResultSet(w);
            } catch (Throwable ignored) {
            }
          }
        } catch (Throwable e) {
          errs.add(e);
          borrowed.countDown();
        }
      }, "tdb934-borrow-" + i);
      t.start();
      threads.add(t);
    }
    start.countDown();
    check(borrowed.await(20, TimeUnit.SECONDS), "并发线程未能在 20s 内借满连接");
    Thread.sleep(100);
    release.countDown();
    for (Thread t : threads) {
      t.join(30000);
    }
    if (!errs.isEmpty()) {
      throw new AssertionError("并发查询失败: " + errs.get(0), errs.get(0));
    }
    return sessions;
  }

  private static void execTableSql(String sql) throws Exception {
    ITableSessionPool p = new TableSessionPoolBuilder()
        .nodeUrls(nodeUrls())
        .enableAutoFetch(false)
        .build();
    try {
      ITableSession s = p.getSession();
      try {
        s.executeNonQueryStatement(sql);
      } finally {
        s.close();
      }
    } finally {
      p.close();
    }
  }

  private static void dropTableDatabaseQuietly(String db) {
    try {
      execTableSql("DROP DATABASE IF EXISTS " + db);
    } catch (Throwable ignored) {
    }
  }

  private static void expectIllegalArgument(String label, String expectedEn, String expectedZh,
      Runnable action) {
    try {
      action.run();
      throw new AssertionError(label + " 未抛出 IllegalArgumentException");
    } catch (IllegalArgumentException e) {
      String m = e.getMessage();
      boolean ok = expectedEn.equals(m) || expectedZh.equals(m);
      check(ok, label + " 异常消息不符: [" + m + "]");
    } catch (AssertionError e) {
      throw e;
    } catch (Throwable t) {
      throw new AssertionError(label + " 抛出异常类型不符: " + t, t);
    }
  }

  // ==================== TimechoDB-13704 (TC934-02) ====================
  @Test(priority = 10)
  public void testBuilderApiAndDefaults() throws Exception {
    SessionPool p0 = baseBuilder(3).build();
    try {
      check(p0.getCoreSize() == 0, "SessionPool 默认 coreSize 应为 0，实际 " + p0.getCoreSize());
      check(p0.getMaxIdleTimeInMs() == 0L,
          "SessionPool 默认 maxIdleTimeInMs 应为 0，实际 " + p0.getMaxIdleTimeInMs());
      check(evictorOf(p0) == null, "默认配置不应创建 idleEvictor");
      check(evictorThreads() == 0, "默认配置不应存在 SessionPoolIdleEvictor 线程");
    } finally {
      p0.close();
    }

    SessionPool p1 = baseBuilder(3).coreSize(2).maxIdleTimeInMs(5000).build();
    try {
      check(p1.getCoreSize() == 2, "显式 coreSize 应为 2，实际 " + p1.getCoreSize());
      check(p1.getMaxIdleTimeInMs() == 5000L,
          "显式 maxIdleTimeInMs 应为 5000，实际 " + p1.getMaxIdleTimeInMs());
      check(evictorOf(p1) != null, "显式参数应创建 idleEvictor");
      check(waitUntil(() -> evictorThreads() >= 1, 2000), "显式参数应启动 SessionPoolIdleEvictor 线程");
    } finally {
      p1.close();
      waitThreadsZero(3000);
    }

    ITableSessionPool tp0 = new TableSessionPoolBuilder()
        .nodeUrls(nodeUrls()).maxSize(3).enableAutoFetch(false).build();
    try {
      SessionPool inner = (SessionPool) getField(tp0, "sessionPool");
      check(tp0.getClass().getName().equals("org.apache.iotdb.session.pool.TableSessionPool"),
          "TableSessionPoolBuilder 构建类型不符: " + tp0.getClass().getName());
      check(inner.getCoreSize() == 0, "TableSessionPool 默认 coreSize 应为 0，实际 " + inner.getCoreSize());
      check(inner.getMaxIdleTimeInMs() == 0L,
          "TableSessionPool 默认 maxIdleTimeInMs 应为 0，实际 " + inner.getMaxIdleTimeInMs());
    } finally {
      tp0.close();
    }

    ITableSessionPool tp1 = new TableSessionPoolBuilder()
        .nodeUrls(nodeUrls()).maxSize(3).coreSize(2).maxIdleTimeInMs(5000)
        .enableAutoFetch(false).build();
    try {
      SessionPool inner = (SessionPool) getField(tp1, "sessionPool");
      check(inner.getCoreSize() == 2, "TableSessionPool 显式 coreSize 应为 2，实际 " + inner.getCoreSize());
      check(inner.getMaxIdleTimeInMs() == 5000L,
          "TableSessionPool 显式 maxIdleTimeInMs 应为 5000，实际 " + inner.getMaxIdleTimeInMs());
    } finally {
      tp1.close();
      waitThreadsZero(3000);
    }
  }

  // ==================== TimechoDB-13705 (TC934-03) ====================
  @Test(priority = 20)
  public void testIllegalArgumentsAndBoundary() throws Exception {
    expectIllegalArgument("maxSize=0", "the maxSize 0 must be positive", "maxSize 0 必须为正数",
        () -> baseBuilder(0).build());
    expectIllegalArgument("maxSize=-1", "the maxSize -1 must be positive", "maxSize -1 必须为正数",
        () -> baseBuilder(-1).build());
    expectIllegalArgument("coreSize=-1", "the coreSize -1 must be in [0, maxSize(3)]",
        "coreSize -1 必须位于 [0, maxSize(3)] 范围内",
        () -> baseBuilder(3).coreSize(-1).build());
    expectIllegalArgument("coreSize=4(maxSize=3)", "the coreSize 4 must be in [0, maxSize(3)]",
        "coreSize 4 必须位于 [0, maxSize(3)] 范围内",
        () -> baseBuilder(3).coreSize(4).build());
    expectIllegalArgument("maxIdleTimeInMs=-1", "the maxIdleTimeInMs -1 must not be negative",
        "maxIdleTimeInMs -1 不能为负数",
        () -> baseBuilder(3).maxIdleTimeInMs(-1).build());
    expectIllegalArgument("TableSessionPool maxSize=0", "the maxSize 0 must be positive",
        "maxSize 0 必须为正数",
        () -> new TableSessionPoolBuilder().nodeUrls(nodeUrls()).maxSize(0).build());
    expectIllegalArgument("TableSessionPool coreSize=4(maxSize=3)",
        "the coreSize 4 must be in [0, maxSize(3)]", "coreSize 4 必须位于 [0, maxSize(3)] 范围内",
        () -> new TableSessionPoolBuilder().nodeUrls(nodeUrls()).maxSize(3).coreSize(4).build());
    expectIllegalArgument("TableSessionPool maxIdle=-1", "the maxIdleTimeInMs -1 must not be negative",
        "maxIdleTimeInMs -1 不能为负数",
        () -> new TableSessionPoolBuilder().nodeUrls(nodeUrls()).maxSize(3).maxIdleTimeInMs(-1).build());

    SessionPool b1 = baseBuilder(3).coreSize(0).build();
    b1.close();
    SessionPool b2 = baseBuilder(3).coreSize(3).build();
    b2.close();
    SessionPool b3 = baseBuilder(3).maxIdleTimeInMs(0).build();
    b3.close();
    waitThreadsZero(3000);
  }

  // ==================== TimechoDB-13706 (TC934-04) ====================
  @Test(priority = 30)
  public void testDefaultConfigKeepsIdleConnections() throws Exception {
    SessionPool pool = baseBuilder(3).build(); // 默认 coreSize=0, maxIdleTimeInMs=0
    try {
      concurrentQueries(pool, 3);
      check(sizeOf(pool) == 3, "3 并发归还后池总连接数应为 3，实际 " + sizeOf(pool));
      check(evictorThreads() == 0, "默认 0/0 配置不应存在 evictor 线程");
      Thread.sleep(3000);
      check(sizeOf(pool) == 3, "默认 0/0 等待后连接数应保持 3，实际 " + sizeOf(pool));
      check(evictorThreads() == 0, "默认 0/0 等待后仍不应存在 evictor 线程");
      queryOnce(pool);
    } finally {
      pool.close();
    }
  }

  // ==================== TimechoDB-13708 (TC934-06) ====================
  @Test(priority = 40)
  public void testIdleEvictionToCoreSize() throws Exception {
    SessionPool pool = baseBuilder(3).coreSize(1).maxIdleTimeInMs(2000).build();
    try {
      concurrentQueries(pool, 3);
      check(sizeOf(pool) == 3, "3 并发归还后池总连接数应为 3，实际 " + sizeOf(pool));
      check(waitUntil(() -> evictorThreads() >= 1, 2000), "应存在 SessionPoolIdleEvictor 线程");
      check(waitUntil(() -> sizeOf(pool) == 1, 10000),
          "等待空闲回收后总连接数应收敛到 coreSize=1，实际 " + sizeOf(pool));
      queryOnce(pool);
      check(sizeOf(pool) >= 1, "回收后查询应可用");
    } finally {
      pool.close();
      waitThreadsZero(3000);
    }
  }

  // ==================== TimechoDB-13709 (TC934-07) ====================
  @Test(priority = 50)
  public void testRetainCoreSizeAndRefreshIdleTimer() throws Exception {
    SessionPool pool = baseBuilder(4).coreSize(2).maxIdleTimeInMs(3000).build();
    try {
      concurrentQueries(pool, 2);
      Thread.sleep(4500); // > maxIdle(3000) + checkInterval(1500) 的一个周期
      check(sizeOf(pool) == 2, "总连接数 <= coreSize 时不应回收，实际 size=" + sizeOf(pool));

      concurrentQueries(pool, 4);
      check(sizeOf(pool) == 4, "4 并发归还后 size 应为 4，实际 " + sizeOf(pool));
      List<ISession> before = queueSessions(pool);
      check(before.size() == 4, "空闲队列应有 4 个会话，实际 " + before.size());
      ISession newest = before.get(0);
      ISession oldest = before.get(before.size() - 1);

      // 同包/反射 helper：取出最旧空闲连接后立即归还，模拟 1.5s 内再次借用并归还（刷新空闲计时）
      Object q = getField(pool, "queue");
      Method pollLast = q.getClass().getMethod("pollLast");
      Object tail = pollLast.invoke(q);
      ISession refreshed = (ISession) getField(tail, "session");
      check(refreshed == oldest, "队列尾部应是最旧空闲连接");
      Method putBack = SessionPool.class.getDeclaredMethod("putBack", ISession.class);
      putBack.setAccessible(true);
      putBack.invoke(pool, refreshed);

      check(waitUntil(() -> sizeOf(pool) == 2, 12000),
          "回收后总连接数应收敛到 coreSize=2，实际 " + sizeOf(pool));
      List<ISession> after = queueSessions(pool);
      check(after.contains(refreshed), "刷新过空闲计时的连接应被保留");
      check(after.contains(newest), "最新归还的连接应被保留");
      check(!after.contains(before.get(1)) && !after.contains(before.get(2)),
          "未刷新的两条旧空闲连接应被回收");
      queryOnce(pool);
    } finally {
      pool.close();
      waitThreadsZero(3000);
    }
  }

  // ==================== TimechoDB-13710 (TC934-08) ====================
  @Test(priority = 60)
  public void testEvictionEnableConditionsAndCheckInterval() throws Exception {
    SessionPool a = baseBuilder(3).coreSize(0).maxIdleTimeInMs(0).build();
    try {
      check(evictorOf(a) == null && evictorThreads() == 0,
          "coreSize=0,maxIdle=0 不应创建 evictor");
    } finally {
      a.close();
    }

    SessionPool b = baseBuilder(3).coreSize(3).maxIdleTimeInMs(2000).build();
    try {
      check(evictorOf(b) == null && evictorThreads() == 0,
          "coreSize==maxSize 不应创建 evictor");
      concurrentQueries(b, 3);
      Thread.sleep(3000);
      check(sizeOf(b) == 3, "coreSize==maxSize 时不应回收，实际 " + sizeOf(b));
    } finally {
      b.close();
    }

    SessionPool c = baseBuilder(3).coreSize(0).maxIdleTimeInMs(500).build();
    try {
      check(waitUntil(() -> evictorThreads() >= 1, 2000), "maxIdle=500 应启动 evictor");
      queryOnce(c);
      check(sizeOf(c) == 1, "1 次查询归还后 size 应为 1，实际 " + sizeOf(c));
      long t0 = System.currentTimeMillis();
      boolean evicted = waitUntil(() -> sizeOf(c) == 0, 5000);
      long elapsed = System.currentTimeMillis() - t0;
      check(evicted, "maxIdle=500 应在 5s 内回收空闲连接，实际 size=" + sizeOf(c));
      check(elapsed >= 500, "检查间隔应有下限（实测回收耗时仅 " + elapsed + "ms）");
    } finally {
      c.close();
      waitThreadsZero(3000);
    }
  }

  // ==================== TimechoDB-13711 (TC934-09) ====================
  @Test(priority = 70)
  public void testConcurrentBorrowReturnWithEviction() throws Exception {
    SessionPool pool = baseBuilder(5).coreSize(1).maxIdleTimeInMs(1000).build();
    try {
      int nThreads = 20;
      int loops = 100;
      CountDownLatch start = new CountDownLatch(1);
      AtomicInteger ok = new AtomicInteger();
      List<Throwable> errs = Collections.synchronizedList(new ArrayList<>());
      List<Thread> threads = new ArrayList<>();
      for (int i = 0; i < nThreads; i++) {
        Thread t = new Thread(() -> {
          try {
            start.await();
            for (int k = 0; k < loops; k++) {
              queryOnce(pool);
              ok.incrementAndGet();
            }
          } catch (Throwable e) {
            errs.add(e);
          }
        }, "tdb934-load-" + i);
        t.start();
        threads.add(t);
      }
      start.countDown();
      for (Thread t : threads) {
        t.join(60000);
      }
      check(ok.get() == nThreads * loops && errs.isEmpty(),
          "2000 次并发查询应全部成功，实际 ok=" + ok.get() + " errs=" + errs.size()
              + (errs.isEmpty() ? "" : " first=" + errs.get(0)));
      check(waitUntil(() -> sizeOf(pool) == 1, 10000),
          "并发结束后应收敛到 coreSize=1，实际 " + sizeOf(pool));
      queryOnce(pool);
    } finally {
      pool.close();
      waitThreadsZero(3000);
    }
  }

  // ==================== TimechoDB-13712 (TC934-10) ====================
  @Test(priority = 80)
  public void testCloseRaceAndClosedPool() throws Exception {
    for (int round = 1; round <= 3; round++) {
      SessionPool pool = baseBuilder(1).coreSize(0).maxIdleTimeInMs(1000).build();
      SessionDataSetWrapper held = pool.executeQueryStatement("show version");
      check(pool.currentOccupiedSize() == 1, "占满连接后 occupied 应为 1");
      final Throwable[] waiterErr = new Throwable[1];
      CountDownLatch started = new CountDownLatch(1);
      Thread waiter = new Thread(() -> {
        try {
          started.countDown();
          queryOnce(pool);
        } catch (Throwable e) {
          waiterErr[0] = e;
        }
      }, "tdb934-waiter-" + round);
      waiter.start();
      started.await(5, TimeUnit.SECONDS);
      Thread.sleep(600);
      check(waiter.isAlive(), "等待借连接的线程应处于阻塞状态");
      pool.close();
      waiter.join(10000);
      Throwable e = waiterErr[0];
      check(e instanceof IoTDBConnectionException,
          "等待线程关闭后应抛 IoTDBConnectionException，实际 " + e);
      String msg = e.getMessage();
      check(msg != null && (msg.contains("Session pool is closed")
          || msg.contains("Session 连接池已关闭")), "关闭异常消息不符: " + msg);
      check(closedOf(pool), "close() 后 closed 标志应为 true");
      check(waitUntil(() -> evictorThreads() == 0, 3000), "close() 后 evictor 线程应退出");
      check(occupiedSize(pool) == 0 && queueSize(pool) == 0,
          "close() 后占用/空闲队列应清空");
      try {
        pool.closeResultSet(held);
      } catch (Throwable ignored) {
      }
      Throwable after = null;
      try {
        queryOnce(pool);
      } catch (Throwable t) {
        after = t;
      }
      check(after instanceof IoTDBConnectionException,
          "关闭后借出应抛 IoTDBConnectionException，实际 " + after);
      check(after.getMessage() != null && (after.getMessage().contains("Session pool is closed")
          || after.getMessage().contains("Session 连接池已关闭")),
          "关闭后借出异常消息不符: " + after.getMessage());
    }
  }

  // ==================== TimechoDB-13713 (TC934-11) ====================
  @Test(priority = 90)
  public void testTableSessionPoolConfigAndEviction() throws Exception {
    String db = "tdb934_auto_table";
    dropTableDatabaseQuietly(db);
    ITableSessionPool pool = null;
    try {
      execTableSql("CREATE DATABASE " + db);
      execTableSql("CREATE TABLE IF NOT EXISTS " + db
          + ".t(tag1 TAG, attr1 ATTRIBUTE, m1 FLOAT FIELD)");
      final ITableSessionPool tablePool = new TableSessionPoolBuilder()
          .nodeUrls(nodeUrls())
          .database(db)
          .maxSize(3)
          .coreSize(1)
          .maxIdleTimeInMs(2000)
          .enableAutoFetch(false)
          .build();
      pool = tablePool;
      SessionPool inner = (SessionPool) getField(tablePool, "sessionPool");
      check(inner.getCoreSize() == 1, "TableSessionPool 内部 coreSize 应为 1");
      check(inner.getMaxIdleTimeInMs() == 2000L, "TableSessionPool 内部 maxIdle 应为 2000");

      int n = 3;
      CountDownLatch start = new CountDownLatch(1);
      CountDownLatch borrowed = new CountDownLatch(n);
      CountDownLatch release = new CountDownLatch(1);
      List<Throwable> errs = Collections.synchronizedList(new ArrayList<>());
      List<Thread> threads = new ArrayList<>();
      long baseTs = System.currentTimeMillis();
      for (int i = 0; i < n; i++) {
        final int idx = i;
        Thread t = new Thread(() -> {
          try {
            start.await();
            ITableSession ts = tablePool.getSession();
            borrowed.countDown();
            release.await();
            try {
              ts.executeNonQueryStatement("INSERT INTO t(time,tag1,attr1,m1) VALUES ("
                  + (baseTs + idx) + ",'tag" + idx + "','attr" + idx + "'," + (idx + 1) + ".5)");
            } finally {
              ts.close();
            }
          } catch (Throwable e) {
            errs.add(e);
            borrowed.countDown();
          }
        }, "tdb934-table-" + i);
        t.start();
        threads.add(t);
      }
      start.countDown();
      check(borrowed.await(20, TimeUnit.SECONDS), "3 个线程未能同时借到 TableSession");
      Thread.sleep(100);
      release.countDown();
      for (Thread t : threads) {
        t.join(30000);
      }
      check(errs.isEmpty(), "3 个 TableSession 并发插入应成功，错误数 " + errs.size()
          + (errs.isEmpty() ? "" : " first=" + errs.get(0)));
      check(sizeOf(inner) == 3, "3 并发后内部 size 应为 3，实际 " + sizeOf(inner));
      check(waitUntil(() -> sizeOf(inner) == 1, 10000),
          "TableSessionPool 应回收至 coreSize=1，实际 " + sizeOf(inner));

      ITableSession qs = tablePool.getSession();
      int rows = 0;
      try {
        SessionDataSet ds = qs.executeQueryStatement("SELECT * FROM t");
        while (ds.hasNext()) {
          ds.next();
          rows++;
        }
        ds.closeOperationHandle();
      } finally {
        qs.close();
      }
      check(rows >= 3, "表模型查询应返回 >=3 行，实际 " + rows);
    } finally {
      if (pool != null) {
        try {
          pool.close();
        } catch (Throwable ignored) {
        }
      }
      waitThreadsZero(3000);
      dropTableDatabaseQuietly(db);
    }
  }

  // ==================== TimechoDB-13714 (TC934-12) ====================
  @Test(priority = 100)
  public void testEnterpriseTableSessionPoolBuilderChainStaticType() {
    Class<?> builderClass;
    try {
      builderClass = Class.forName("com.timecho.iotdb.session.pool.TableSessionPoolBuilder");
    } catch (ClassNotFoundException e) {
      throw new AssertionError(
          "企业版 com.timecho.iotdb.session.pool.TableSessionPoolBuilder 不在 session-java 测试程序依赖 classpath 中"
              + "（timecho-session 未随构建安装），无法自动验证企业版封装链式返回类型；"
              + "源码编译核验已确认其缺少 coreSize/maxIdleTimeInMs override，导致链式静态返回类型退化为父类",
          e);
    }
    try {
      Method coreSize = builderClass.getMethod("coreSize", int.class);
      check(coreSize.getReturnType().equals(builderClass),
          "企业版 TableSessionPoolBuilder.coreSize(int) 返回类型应为 " + builderClass.getName()
              + "，实际为 " + coreSize.getReturnType().getName()
              + "（缺少 override，链式静态返回类型退化）");
      Method maxIdle = builderClass.getMethod("maxIdleTimeInMs", long.class);
      check(maxIdle.getReturnType().equals(builderClass),
          "企业版 TableSessionPoolBuilder.maxIdleTimeInMs(long) 返回类型应为 " + builderClass.getName()
              + "，实际为 " + maxIdle.getReturnType().getName()
              + "（缺少 override，链式静态返回类型退化）");
      Method build = builderClass.getMethod("build");
      check(build.getReturnType().getName().equals("com.timecho.iotdb.isession.pool.ITableSessionPool"),
          "企业版 TableSessionPoolBuilder.build() 返回类型应为 com.timecho.iotdb.isession.pool.ITableSessionPool，实际为 "
              + build.getReturnType().getName());
    } catch (NoSuchMethodException e) {
      throw new AssertionError("企业版 TableSessionPoolBuilder 缺少预期方法: " + e.getMessage(), e);
    }
  }

  // ==================== TimechoDB-13715 (TC934-13) ====================
  @Test(priority = 110)
  public void testWorkorderBigObjectMemoryEviction() throws Exception {
    String db = "root.tdb934_auto_mem";
    String payload = "x".repeat(10 * 1024 * 1024);
    int n = 5;
    Session admin = PrepareConnection.getSessionTreeModel();
    try {
      try {
        admin.deleteDatabase(db);
      } catch (Throwable ignored) {
      }
      admin.createDatabase(db);

      // 启用回收组：每线程独立 SessionPool(maxSize=1, coreSize=0, maxIdleTimeInMs=2000)
      List<SessionPool> enabledPools = new ArrayList<>();
      runMemoryGroup(enabledPools, n, payload, true, 2000, db);
      check(waitUntil(() -> {
        for (SessionPool p : enabledPools) {
          if (sizeOf(p) != 0) {
            return false;
          }
        }
        return true;
      }, 12000), "启用回收组：空闲超时后各池应回收至 size=0");
      for (SessionPool p : enabledPools) {
        p.close();
      }

      // 对照组：默认 0/0 不回收
      List<SessionPool> controlPools = new ArrayList<>();
      runMemoryGroup(controlPools, n, payload, false, 0, db);
      Thread.sleep(3000);
      for (SessionPool p : controlPools) {
        check(sizeOf(p) == 1, "对照组：默认 0/0 应保持 1 条空闲连接，实际 " + sizeOf(p));
      }
      for (SessionPool p : controlPools) {
        p.close();
      }
      waitThreadsZero(3000);

      // 数据正确性：每个设备 2 行（启用组 1 行 + 对照组 1 行）
      SessionPool qp = baseBuilder(1).build();
      int totalRows = 0;
      try {
        for (int i = 0; i < n; i++) {
          SessionDataSetWrapper w = qp.executeQueryStatement(
              "SELECT count(s) FROM " + db + ".mem" + i);
          while (w.hasNext()) {
            Object v = w.next().getFields().get(0).getObjectValue(TSDataType.INT64);
            if (v != null) {
              totalRows += ((Number) v).intValue();
            }
          }
          qp.closeResultSet(w);
        }
      } finally {
        qp.close();
      }
      check(totalRows == 2 * n, "大对象数据查询应为 " + (2 * n) + " 行，实际 " + totalRows);
    } finally {
      try {
        admin.deleteDatabase(db);
      } catch (Throwable ignored) {
      }
      try {
        admin.close();
      } catch (Throwable ignored) {
      }
      waitThreadsZero(4000);
    }
  }

  private static void runMemoryGroup(List<SessionPool> pools, int n, String payload,
      boolean evict, long maxIdleMs, String db) throws Exception {
    CountDownLatch start = new CountDownLatch(1);
    List<Throwable> errs = Collections.synchronizedList(new ArrayList<>());
    List<Thread> threads = new ArrayList<>();
    long baseTs = System.currentTimeMillis();
    for (int i = 0; i < n; i++) {
      final int idx = i;
      SessionPool p = evict
          ? baseBuilder(1).coreSize(0).maxIdleTimeInMs(maxIdleMs).build()
          : baseBuilder(1).build();
      pools.add(p);
      Thread t = new Thread(() -> {
        try {
          start.await();
          p.insertRecord(db + ".mem" + idx, baseTs + idx, Collections.singletonList("s"),
              Collections.singletonList(TSDataType.TEXT), Collections.singletonList(payload));
        } catch (Throwable e) {
          errs.add(e);
        }
      }, "tdb934-mem-" + idx);
      t.start();
      threads.add(t);
    }
    start.countDown();
    for (Thread t : threads) {
      t.join(120000);
    }
    check(errs.isEmpty(), (evict ? "启用" : "对照") + "组大对象写入失败: " + errs.size()
        + (errs.isEmpty() ? "" : " first=" + errs.get(0)));
  }

  // ==================== TimechoDB-13718 (TC934-16) ====================
  @Test(priority = 120)
  public void testCoreSizeLazyCreation() throws Exception {
    SessionPool pool = baseBuilder(3).coreSize(2).maxIdleTimeInMs(2000).build();
    try {
      check(sizeOf(pool) == 0, "构建后不应预热连接，size 应为 0，实际 " + sizeOf(pool));
      check(waitUntil(() -> evictorThreads() >= 1, 2000), "coreSize<maxSize 且 maxIdle>0 应调度 evictor");
      queryOnce(pool);
      check(sizeOf(pool) == 1, "首次查询后 size 应为 1，实际 " + sizeOf(pool));
      Thread.sleep(4000); // > maxIdle(2000) + interval(1000)
      check(sizeOf(pool) == 1, "总连接数 <= coreSize 时等待后应保持 1，实际 " + sizeOf(pool));
    } finally {
      pool.close();
      waitThreadsZero(3000);
    }
  }

  // ==================== TimechoDB-13719 (TC934-17) ====================
  @Test(priority = 130)
  public void testTableSessionPoolCloseAndEvictorCleanup() throws Exception {
    String db = "tdb934_auto_close";
    dropTableDatabaseQuietly(db);
    ITableSessionPool pool = null;
    try {
      execTableSql("CREATE DATABASE " + db);
      execTableSql("CREATE TABLE IF NOT EXISTS " + db
          + ".t(tag1 TAG, attr1 ATTRIBUTE, m1 FLOAT FIELD)");
      pool = new TableSessionPoolBuilder()
          .nodeUrls(nodeUrls())
          .database(db)
          .maxSize(3)
          .coreSize(0)
          .maxIdleTimeInMs(1000)
          .enableAutoFetch(false)
          .build();
      final ITableSessionPool closedPool = pool;
      SessionPool inner = (SessionPool) getField(closedPool, "sessionPool");
      ITableSession ts = closedPool.getSession();
      try {
        SessionDataSet ds = ts.executeQueryStatement("SELECT * FROM t LIMIT 1");
        while (ds.hasNext()) {
          ds.next();
        }
        ds.closeOperationHandle();
      } finally {
        ts.close();
      }
      check(sizeOf(inner) == 1, "查询归还后 size 应为 1，实际 " + sizeOf(inner));
      check(waitUntil(() -> evictorThreads() >= 1, 2000), "应存在 evictor 线程");
      closedPool.close();
      pool = null;
      check(closedOf(inner), "close() 后 closed 标志应为 true");
      check(occupiedSize(inner) == 0 && queueSize(inner) == 0, "close() 后队列应清空");
      check(waitUntil(() -> evictorThreads() == 0, 3000), "close() 后 evictor 线程应退出");
      Throwable after = null;
      try {
        ITableSession s2 = closedPool.getSession();
        s2.close();
      } catch (Throwable t) {
        after = t;
      }
      check(after instanceof IoTDBConnectionException,
          "关闭后从原 TableSessionPool 取会话应抛 IoTDBConnectionException，实际 " + after);
      check(after.getMessage() != null && (after.getMessage().contains("Session pool is closed")
          || after.getMessage().contains("Session 连接池已关闭")),
          "关闭后取会话异常消息不符: " + after.getMessage());
    } finally {
      if (pool != null) {
        try {
          pool.close();
        } catch (Throwable ignored) {
        }
      }
      waitThreadsZero(3000);
      dropTableDatabaseQuietly(db);
    }
  }

}
