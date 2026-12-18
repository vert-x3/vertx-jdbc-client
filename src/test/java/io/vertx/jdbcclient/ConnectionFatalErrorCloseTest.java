/*
 * Copyright (c) 2011-2026 The original author or authors
 * ------------------------------------------------------
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Eclipse Public License v1.0
 * and Apache License v2.0 which accompanies this distribution.
 *
 *     The Eclipse Public License is available at
 *     http://www.eclipse.org/legal/epl-v10.html
 *
 *     The Apache License v2.0 is available at
 *     http://www.opensource.org/licenses/apache2.0.php
 *
 * You may elect to redistribute this code under either of these licenses.
 */

package io.vertx.jdbcclient;

import io.vertx.core.Vertx;
import io.vertx.ext.unit.Async;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;

import javax.sql.DataSource;
import java.io.PrintWriter;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A connection dropped by the pool after a fatal error must be closed on the underlying
 * {@link DataSource}, otherwise a pooling DataSource (c3p0, HikariCP, ...) never gets its slot back
 * and Vert.x drains it until no connection is available.
 */
@RunWith(VertxUnitRunner.class)
public class ConnectionFatalErrorCloseTest {

  /**
   * A DataSource that caps the number of checked out connections and only gives a slot back when
   * the wrapper's {@link Connection#close()} is called, like a pooling DataSource does. Queries whose
   * SQL equals {@link #failSql} fail with {@link #failSqlState} while it is non-null.
   */
  static class PoolingDataSource implements DataSource {

    final int maxConnections;
    final AtomicInteger checkedOut = new AtomicInteger();
    final AtomicInteger closed = new AtomicInteger();
    final List<Connection> realConnections = new CopyOnWriteArrayList<>();
    final String jdbcUrl;
    volatile String failSql;
    volatile String failSqlState;

    PoolingDataSource(int maxConnections) {
      this.maxConnections = maxConnections;
      this.jdbcUrl = "jdbc:hsqldb:mem:fatal_close_" + System.nanoTime();
    }

    @Override
    public Connection getConnection() throws SQLException {
      if (checkedOut.incrementAndGet() > maxConnections) {
        checkedOut.decrementAndGet();
        throw new SQLException("No connection available: all " + maxConnections + " connections are checked out and never returned");
      }
      Connection real = DriverManager.getConnection(jdbcUrl);
      realConnections.add(real);
      AtomicBoolean isClosed = new AtomicBoolean();
      Connection[] proxyRef = new Connection[1];
      InvocationHandler connectionHandler = (proxy, method, args) -> {
        String name = method.getName();
        if (name.equals("close")) {
          if (isClosed.compareAndSet(false, true)) {
            closed.incrementAndGet();
            checkedOut.decrementAndGet();
          }
          if (!real.isClosed()) {
            real.close();
          }
          return null;
        }
        if (name.equals("isClosed")) {
          return isClosed.get() || real.isClosed();
        }
        if (name.equals("createStatement")) {
          Statement statement = (Statement) invoke(real, method, args);
          String failSql = this.failSql;
          String failSqlState = this.failSqlState;
          Connection outer = proxyRef[0];
          return Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{Statement.class}, (sp, sm, sa) -> {
            String sname = sm.getName();
            if ((sname.equals("execute") || sname.equals("executeQuery") || sname.equals("executeUpdate"))
              && sa != null && sa.length > 0 && sa[0] instanceof String
              && failSql != null && failSql.equals(sa[0])) {
              throw new SQLException("injected failure", failSqlState);
            }
            if (sname.equals("getConnection")) {
              return outer;
            }
            return invoke(statement, sm, sa);
          });
        }
        return invoke(real, method, args);
      };
      Connection proxy = (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{Connection.class}, connectionHandler);
      proxyRef[0] = proxy;
      return proxy;
    }

    private static Object invoke(Object target, java.lang.reflect.Method method, Object[] args) throws Throwable {
      try {
        return method.invoke(target, args);
      } catch (InvocationTargetException e) {
        throw e.getCause();
      }
    }

    @Override
    public Connection getConnection(String username, String password) throws SQLException {
      return getConnection();
    }

    @Override
    public PrintWriter getLogWriter() {
      return null;
    }

    @Override
    public void setLogWriter(PrintWriter out) {
    }

    @Override
    public void setLoginTimeout(int seconds) {
    }

    @Override
    public int getLoginTimeout() {
      return 0;
    }

    @Override
    public java.util.logging.Logger getParentLogger() throws SQLFeatureNotSupportedException {
      throw new SQLFeatureNotSupportedException();
    }

    @Override
    public <T> T unwrap(Class<T> iface) throws SQLException {
      throw new SQLException();
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) {
      return false;
    }
  }

  private Vertx vertx;
  private PoolingDataSource dataSource;
  private Pool client;

  @Before
  public void setUp() {
    vertx = Vertx.vertx();
    dataSource = new PoolingDataSource(1);
    client = JDBCPool.pool(vertx, dataSource, new PoolOptions().setMaxSize(1));
  }

  @After
  public void after(TestContext ctx) {
    client.close().onComplete(ctx.asyncAssertSuccess(v -> {
      vertx.close().onComplete(ctx.asyncAssertSuccess());
    }));
  }

  @Test
  public void testFatalErrorClosesConnection(TestContext should) {
    Async test = should.async();
    client
      .query("SELECT 1 FROM (VALUES(0))")
      .execute()
      .onFailure(should::fail)
      .onSuccess(rows -> {
        should.assertEquals(1, dataSource.checkedOut.get());
        dataSource.failSql = "SELECT 1 FROM (VALUES(0))";
        dataSource.failSqlState = "08001";
        client
          .query("SELECT 1 FROM (VALUES(0))")
          .execute()
          .onSuccess(r -> should.fail("query on a fatally broken connection should not succeed"))
          .onFailure(err -> {
            // The dropped connection must be closed so the DataSource slot comes back
            should.assertEquals(0, dataSource.checkedOut.get(), "connection was not closed on its DataSource");
            should.assertEquals(1, dataSource.closed.get(), "connection close was not called");
            // A pooling DataSource capped at one connection must serve a fresh connection
            dataSource.failSql = null;
            dataSource.failSqlState = null;
            awaitRecovery(should, test, 10);
          });
      });
  }

  @Test
  public void testNonFatalErrorKeepsConnection(TestContext should) {
    Async test = should.async();
    client
      .query("SELECT 1 FROM (VALUES(0))")
      .execute()
      .onFailure(should::fail)
      .onSuccess(rows -> {
        dataSource.failSql = "SELECT 1 FROM (VALUES(0))";
        dataSource.failSqlState = "22012";
        client
          .query("SELECT 1 FROM (VALUES(0))")
          .execute()
          .onSuccess(r -> should.fail("query should have failed with the injected non-fatal error"))
          .onFailure(err -> {
            should.assertEquals(1, dataSource.checkedOut.get(), "non-fatal error must not close the connection");
            should.assertEquals(0, dataSource.closed.get(), "non-fatal error must not close the connection");
            dataSource.failSql = null;
            dataSource.failSqlState = null;
            awaitRecovery(should, test, 10);
          });
      });
  }

  @Test
  public void testPhysicalConnectionClosedUnderneath(TestContext should) {
    Async test = should.async();
    client
      .query("SELECT 1 FROM (VALUES(0))")
      .execute()
      .onFailure(should::fail)
      .onSuccess(rows -> {
        should.assertEquals(1, dataSource.checkedOut.get());
        try {
          dataSource.realConnections.get(0).close();
        } catch (SQLException e) {
          should.fail(e);
        }
        client
          .query("SELECT 1 FROM (VALUES(0))")
          .execute()
          .onSuccess(r -> should.fail("query on a dead connection should not succeed"))
          .onFailure(err -> {
            should.assertEquals(0, dataSource.checkedOut.get(), "connection was not closed on its DataSource");
            should.assertEquals(1, dataSource.closed.get(), "connection close was not called");
            awaitRecovery(should, test, 10);
          });
      });
  }

  @Test
  public void testPoolCloseAfterPhysicalConnectionClosedUnderneath(TestContext should) {
    client
      .query("SELECT 1 FROM (VALUES(0))")
      .execute()
      .onComplete(should.asyncAssertSuccess(rows -> {
        should.assertEquals(1, dataSource.checkedOut.get());
        try {
          dataSource.realConnections.get(0).close();
        } catch (SQLException e) {
          should.fail(e);
        }
        client.close().onComplete(should.asyncAssertSuccess(v -> {
          should.assertEquals(0, dataSource.checkedOut.get(), "connection was not closed on its DataSource");
          should.assertEquals(1, dataSource.closed.get(), "connection close was not called");
        }));
      }));
  }

  private void awaitRecovery(TestContext should, Async test, int remainingAttempts) {
    client
      .query("SELECT 1 FROM (VALUES(0))")
      .execute()
      .onSuccess(rows -> {
        should.assertEquals(1, rows.size());
        test.complete();
      })
      .onFailure(err -> {
        if (remainingAttempts > 0) {
          vertx.setTimer(100, id -> awaitRecovery(should, test, remainingAttempts - 1));
        } else {
          should.fail("the pool did not recover after the connection was dropped: " + err);
        }
      });
  }
}
